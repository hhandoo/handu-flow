---
title: "Configuration reference: config.ini and feed YAML"
description: "Every key of config.ini and of the YAML feed files of handu-flow, with its type, its default and the rule that validates it."
---

# Configuration reference

A handu-flow project is a directory with one `config.ini` and a `feed_configuration/`
folder holding one YAML file (`.yml`) per feed, in any sub-folder layout:

```text
handuflow_dir/
├── config.ini
└── feed_configuration/
    ├── sales/
    │   ├── orders.yml
    │   └── order_lines.yml
    └── customers/
        └── customers.yml
```

Every folder and file in the project folder must have a lower snake_case name: letters, digits
and `_`, starting with a letter (`HF-VALIDATION-012`, `HF-VALIDATION-013`). So a `README.md` or a
folder `Sales-EU` stops every run. Not checked are the log folder, the load reports, and names
that start with a dot in the project folder itself, such as `.git` and `.gitignore`. Each deepest
folder below `feed_configuration/` needs a `.yml` file.

Every file whose name ends in `.yml` (any letter case) anywhere under
`feed_configuration/` is a feed, whatever its folder is called; symlinked folders are
followed (a folder reached twice is read once). The list is made once, when the run is
configured, and each file is read once: validation, the data quality checks and the
loads all use the same list and the same file contents, so a file added or edited while
the run is in progress has no effect on it.

`Orchestrator.run()` validates the directory, `config.ini` and every feed before it reads
any data. A `config.ini` that cannot be read or used at all raises `ConfigurationError`
(next paragraph). Every other rule below is enforced by a validation in
`src/handuflow/platform/validation/validations/`; a violation stops the run with stage
`VALIDATION` and an `HF-VALIDATION-*` code ([ERROR_CODES.md](ERROR_CODES.md)); `error_code` has the
code of the first rule that failed, and the log has all of them.

Validation runs on the context that `SystemConfigurator.configure()` builds, so a
`config.ini` the configurator itself cannot use stops the run earlier:
`Orchestrator.run()` raises `ConfigurationError` (`HF-CONFIGURATION-002`, `-003`, `-005`, `-006`,
`-007`, `-008` or `-009`, [API_REFERENCE.md](API_REFERENCE.md)) and returns no `RunResult`. That is the case for a
missing or unreadable file, invalid INI syntax (no section header, a section or key
written twice), a missing section or key that the configurator reads (every key marked
required below), a non-integer `default_log_level`, `max_bytes`, `backup_count` or
`log_retention_days`, a blank `namespace_comma_separated` part, an unsafe log
location and an invalid `[LOAD_LEASE]`, `[ORCHESTRATION]`, `[OUTBOUND]` or `[RESTORE]` section. Values the configurator accepts but the rules below do not (for example a
blank `system_name`, `environment` or `STAGING_LAYER.format`) stop the run with stage
`VALIDATION`. `config.ini` is read as UTF-8; a leading byte order mark is ignored by the
configurator and by validation alike.

Every feed YAML file must be a single valid YAML mapping: a mapping that has the same key
twice (for example two `target` blocks) is rejected with `HF-VALIDATION-065`, because
YAML requires keys to be unique and a reader would otherwise review one block while the
other is loaded. Merge keys (`<<: *anchor`) may still be overridden.

Each section of a feed file accepts exactly the keys listed in this reference. Any other key, for
example a misspelled optional key such as `depend_on`, `parition_columns` or
`target.catalogue`, is rejected with `HF-VALIDATION-111`; the message names the key, the
file and the closest known key. The keys of `optimize_command.where` (column names) and
of an `enforce_schema` field's `metadata` are data and are not checked; the parameters
of a check are checked by `HF-VALIDATION-084`.

In `config.ini` only `[LOAD_LEASE]`, `[ORCHESTRATION]`, `[OUTBOUND]` and `[RESTORE]` refuse unknown keys. **A misspelled key in
another section, or a misspelled section name, is ignored** and the default applies: with
`log_retention_day = 0`, old logs are still deleted after 10 days.

## config.ini

### [DEFAULT]

| Key | Required | Meaning |
|---|---|---|
| `system_name` | yes | Letters and digits only (`^[A-Za-z0-9]+$`). Also the logger name (see below). |
| `environment` | yes | Free text, for example `dev`, `prod`. |

### [STAGING_LAYER]

Where the staging table of each feed is written. The staging table's name is
`<table_prefix><target namespace>_<hash>__<target name><table_suffix>` in the given
catalog and namespace.

| Key | Required | Meaning |
|---|---|---|
| `catalog` | yes | Catalog of the staging tables, for example `spark_catalog`. |
| `namespace_comma_separated` | yes | Namespace (schema/database) parts, comma separated. |
| `table_prefix` | yes | Prefix of every staging table name. |
| `table_suffix` | yes | Suffix of every staging table name. |
| `format` | yes | Must be set; write `delta`. Staging tables are always Delta tables, whatever it says. |

Every key must be present. `namespace_comma_separated` must not have a blank part and
`format` must not be blank; `catalog`, `table_prefix` and `table_suffix` may be blank (a
blank catalog is the session's current catalog). A missing section is rejected with
`HF-VALIDATION-109`, a missing key or a blank value with `HF-VALIDATION-110` (when the
configurator cannot read the value at all it raises `ConfigurationError` first, see
above).

### [LOGGING]

| Key | Required | Default | Meaning |
|---|---|---|---|
| `type` | yes | | `standard` (one file per run) or `rotating` (size-based rotation). |
| `log_directory_name` | yes | | Folder under the project directory for logs: a relative path such as `logs` or `logs/app`. An absolute path, a URI or a `..` segment is rejected with `HF-CONFIGURATION-005`. Only this folder and the one of the load reports are skipped by the directory checks; a feed folder of the same name is validated like any other. |
| `log_file_name` | yes | | File name stem; with `standard` the run id is appended. A plain name: a `/` or `\` (or a drive prefix such as `C:`) is rejected with `HF-CONFIGURATION-005`. |
| `default_log_level` | yes | | Numeric Python level: `10` DEBUG, `20` INFO, `30` WARNING, `40` ERROR. |
| `log_format` | no | `%(asctime)s - %(name)s - %(levelname)s - %(message)s` | Python `logging` format string. |
| `max_bytes` | no | `1048576` | `rotating` only: size at which the file rotates. |
| `backup_count` | no | `5` | `rotating` only: rotated files kept. |
| `log_retention_days` | no | `10` | `standard` only: day folders older than this are removed. `0` or less keeps everything. Symbolic links inside the log directory are never followed or removed by the purge. |

With `type = standard` each run writes
`<project>/<log_directory_name>/YYYY/MM/DD/<log_file_name>_<run_id>.log`. With `rotating` all
runs share `<project>/<log_directory_name>/<log_file_name>.log`, and older parts are named `.1`,
`.2` and so on; overlapping runs mix their lines in it. Every record is also printed to standard
output, so a scheduler or a notebook shows it too; `default_log_level` applies to both.
`log_directory_name` and `log_file_name` are checked by `SystemConfigurator.configure()`
before anything is written or purged; an invalid value raises `ConfigurationError`
`HF-CONFIGURATION-005`.

Every record is appended to the log file; the file is not re-read or rewritten per
record. A new log file is created through a temporary copy in a private directory of the
current process (made by `tempfile.mkdtemp`: mode 0700, owned by the current user, under
the system temp directory). If that directory is no longer private, the write fails with
`StorageError` `HF-STORAGE-011` (reported on stderr by Python logging) instead of using it.

Each run gets its own logger, named after `system_name`, in
`ConfigurationContext.logging.logger`. Two runs with the same `system_name` in one
process keep their own run logs. The run's handlers are also installed on
`logging.getLogger(system_name)` for code that looks the logger up by name (the last
configured run wins there). The root logger is never changed, also not for
`system_name = root`.

### [LOAD_LEASE]

Optional. Settings of the lease a run takes on each target table, so that two runs of
the same feed never write one target at the same time. Without the section every key has
its default.

Every run takes the lease on each of its targets after validation and before the
`PRE_LOAD` checks, and releases it after `POST_LOAD`. What it guarantees, and what it
does not, is in [load-types.md "Overlapping runs"](load-types.md#overlapping-runs).

```ini
[LOAD_LEASE]
enabled = true
duration_seconds = 900
wait_seconds = 0
poll_seconds = 15
skew_allowance_seconds = 300
history_window = 50
commit_margin_seconds = 300
acquire_margin_seconds = 60
```

| Key | Default | Allowed | Meaning |
|---|---|---|---|
| `enabled` | `true` | `true`/`false` (also `yes`/`no`, `on`/`off`, `1`/`0`) | `false` turns the lease off: no lease is taken, no lease commit is written and nothing fences overlapping runs. Everything else is unchanged; in particular every source is still pinned to one version for the whole run. Use it only when every run of the project is scheduled so that runs never overlap. |
| `duration_seconds` | `900` | `60`..`86400` | How long a lease lasts without renewal. The holder renews it every `duration_seconds / 3`. A renewal needs no Spark task, so a long stage does not hold it up; when heartbeats failed all the same, the load renews the lease itself before it commits. Must exceed the longest single commit on a target. |
| `wait_seconds` | `0` | `0`..`86400` | How long a run waits in total for leases another run holds. `0` refuses at once with `HF-LOAD-023`. A feed's `feed_meta.lease_wait_seconds` overrides it: the run waits for the largest value among its feeds. |
| `poll_seconds` | `15` | `1`..`duration_seconds - 1` | Pause between two looks at a held lease while waiting (each pause varies by up to 20%). |
| `skew_allowance_seconds` | `300` | `0`..`86400` | Added to a holder's lease duration before another run treats its lease as expired. |
| `history_window` | `50` | `1`..`10000` | Number of newest commits of the target's history read first; the read goes deeper when the lease records are older. |
| `commit_margin_seconds` | `duration_seconds / 3` (rounded down) | `1`..two thirds of `duration_seconds` | Lease validity that must remain before a commit on the target. |
| `acquire_margin_seconds` | `60`, or `duration_seconds / 3` (rounded down) when that is smaller | `0`..`duration_seconds - 1` | An acquire whose commit returns later than `duration_seconds - acquire_margin_seconds` after it started is not treated as held. |

Values are whole numbers. Keys of `[DEFAULT]`, which configparser copies into every
section, are ignored here. An unknown key, a value that is not a boolean or a whole
number, a number outside its range, `poll_seconds` not below `duration_seconds`, a
`commit_margin_seconds` above two thirds of `duration_seconds` or an
`acquire_margin_seconds` not below `duration_seconds` is rejected by
`SystemConfigurator.configure()` with `ConfigurationError` `HF-CONFIGURATION-006`. The
settings are in `ConfigurationContext.load_lease`.

The lease lives in the target's own Delta history: acquire, renew, release and break are
commits that change no row and write no change-feed row. All have a `userMetadata` that
starts with `handuflow:lease:`. In `DESCRIBE HISTORY`, acquire, release and break show as
`UPDATE`; a renewal shows as `WRITE` and adds no file. On a target with
`delta.appendOnly = true`, where Delta refuses `UPDATE`, all of them are `WRITE`; on an
unpartitioned one, Delta writes one empty data file for each acquire, release and break,
which `OPTIMIZE` compacts away. Where the driver cannot make a renewal, SQL makes it, and
it looks like an acquire. A target that sets
`delta.setTransactionRetentionDuration` is refused with `HF-LOAD-025`.

### [ORCHESTRATION]

Optional. How many feeds load at the same time.

| Key | Default | Allowed | Meaning |
|---|---|---|---|
| `max_parallel_feeds` | `32` | `1`..`256` | Largest number of feeds of one wave that load at once. The others of the wave wait for a free place; `1` loads one feed after the other. Every load plans its queries on the driver, so lower it when the driver runs short of memory. |

An unknown key or an invalid value is rejected by `SystemConfigurator.configure()` with
`ConfigurationError` `HF-CONFIGURATION-008`. The settings are in
`ConfigurationContext.orchestration`.

### [OUTBOUND]

Optional. Where each run writes its [load report](RUN_REPORT.md):
`<project>/<directory_name>/<YYYY-MM-DD>/<run id>/load_report.html` and `.json`.

| Key | Default | Allowed | Meaning |
|---|---|---|---|
| `enabled` | `true` | `true`/`false` (also `yes`/`no`, `on`/`off`, `1`/`0`) | `false` writes no report. |
| `directory_name` | `outbound` | a relative path below the project folder | Folder of the reports. An absolute path, a URI, a `..` segment, or a folder that is, contains or lies in the log folder or `feed_configuration` is rejected. |

Without `directory_name`, a project whose logs are already in `outbound` uses
`outbound_reports`. An unknown key or an invalid value is rejected by
`SystemConfigurator.configure()` with `ConfigurationError` `HF-CONFIGURATION-007`. The settings
are in `ConfigurationContext.outbound`. Reports are never deleted by handu-flow.

### [RESTORE]

Optional. See [System restore points](restore.md).

| Key | Default | Allowed | Meaning |
|---|---|---|---|
| `enabled` | `true` | `true`/`false` (also `yes`/`no`, `on`/`off`, `1`/`0`) | `false` records no restore points. Existing ones can still be restored, and a restore still holds the runs. |

An unknown key or an invalid value is rejected with `ConfigurationError`
`HF-CONFIGURATION-009`. The setting is in `ConfigurationContext.restore`.

## Feed YAML

```yaml
feed_meta:
  unique_identifier: "orders"          # required, unique across the project
  vacuum_hours: 168                    # required, 168 – 26280
  pipeline: "nightly"                  # optional label
  depends_on: ["customers"]            # optional: feeds that must load first
  lease_wait_seconds: 600              # optional: wait this long for a held target lease

load_details:
  type: "INCREMENTAL_CDC"              # FULL_LOAD | APPEND_LOAD | INCREMENTAL_CDC | SCD_TYPE_2

source:
  catalog:                             # optional; empty = session default catalog
  namespace: ["raw"]                   # list of namespace parts
  name: "orders"
  format: "delta"

target:
  catalog:
  namespace: ["curated"]
  name: "orders"
  format: "delta"

feed_specs:
  primary_key: "order_id"              # required
  composite_key: ["order_id", "line"]  # optional; replaces primary_key as the key
  partition_columns: ["order_date"]    # optional
  optimize_command:                    # optional
    enabled: true
    where: { order_date: "2026-01-01" }
    zorder_by: ["customer_id"]
  custom_selection:                    # optional; FULL_LOAD only
    enabled: false
    sql_file: "sql/orders.sql"
  enforce_schema:                      # optional: select and cast to these fields
    type: struct
    fields:
      - { name: order_id, type: long, nullable: false, metadata: {} }
      - { name: line, type: integer, nullable: false, metadata: {} }
      - { name: order_date, type: date, nullable: true, metadata: {} }
      - { name: customer_id, type: integer, nullable: true, metadata: {} }
      - { name: amount, type: "decimal(18,2)", nullable: true, metadata: {} }

data_quality_checks:                   # required: at least one check group
  - check_group_identifier: "orders_ids"
    description: "order ids are present"
    run_type: "PRE_LOAD"
    column: "order_id"
    checks:
      - name: "null_check"
```

### feed_meta

| Key | Required | Rule |
|---|---|---|
| `unique_identifier` | yes | Non-empty, unique across all feeds. |
| `vacuum_hours` | yes | Integer from 168 (7 days) to 26280 (3 years); `VACUUM` retention for the target. Loads record it as the target's `delta.deletedFileRetentionDuration` (`interval <n> hours`), which Delta 4.5's `VACUUM` uses. Delta requires `delta.logRetentionDuration` to be at least that long, so when `vacuum_hours` is longer than the target's log retention (30 days unless set, or the `spark.databricks.delta.properties.defaults.logRetentionDuration` session default for a new target), the same commit raises `delta.logRetentionDuration` to `interval <n> hours`; a longer log retention is kept. A longer log retention keeps more `_delta_log` files and lets time travel reach further back. |
| `pipeline` | no | Label for grouping feeds. |
| `depends_on` | no | List of `unique_identifier`s that must finish before this feed loads. Unknown ids are rejected (`HF-VALIDATION-101`), and so are cycles, a feed depending on itself included (`HF-VALIDATION-112`, the message shows the cycle, for example `Cycle: feed_a -> feed_b -> feed_a.`), before any data quality check runs. |
| `lease_wait_seconds` | no | Number of seconds from 0 to 86400. How long a run waits in total for target leases another run holds ([LOAD_LEASE] `wait_seconds` when absent). A run waits for the largest value among its feeds, then fails with `HF-LOAD-023`. |

### load_details

`type` is one of `FULL_LOAD`, `APPEND_LOAD`, `INCREMENTAL_CDC`, `SCD_TYPE_2`
([load-types.md](load-types.md)). For the three change-feed types:

- `source.format` and `target.format` must be `delta`;
- `feed_specs.custom_selection.enabled` must not be `true`;
- no two feeds may write the same target table;
- the source table needs `delta.enableChangeDataFeed = true`.

### source and target

`catalog` (optional), `namespace` (list of parts) and `name` identify the table;
`format` is the table format (a `FULL_LOAD` target is always written as a Delta table:
another `target.format` is logged as a warning and the target is tracked as Delta).
Identifiers are normalised (surrounding blanks and one pair of backticks around a name removed, compared case-insensitively); a name with any other
backtick is rejected (`HF-VALIDATION-106` source, `HF-VALIDATION-107` target). Tables are
compared as Spark resolves them: an omitted or blank `catalog` is the session's current
catalog (normally `spark_catalog`), and a namespace whose first part is a catalog of the
session (`[spark_catalog, sales]`) names that catalog. With that comparison:

- no two feeds may write the same target table (`HF-VALIDATION-105`), for every load
  type;
- a feed's target must not be its own source (`HF-VALIDATION-108`).

A target in Spark's session catalog (`spark_catalog`) needs a namespace and a name the
session catalog can create: ASCII letters, digits and underscores only (no dot, hyphen
or space, even inside backticks). The target name is also part of its staging table's
name, so it needs the same characters whenever the staging tables are in the session
catalog. Other names are rejected with `HF-VALIDATION-113`. Targets in other catalogs
follow that catalog's own rules and are not checked here.

### feed_specs

| Key | Rule |
|---|---|
| `primary_key` | Required column name. |
| `composite_key` | Optional list of columns. When given it is the business key instead of `primary_key`. |
| `partition_columns` | Optional list; the target is partitioned by these columns. Write a name as it is in the table; one pair of backticks around it is ignored. A row with an empty value (or the text `__HIVE_DEFAULT_PARTITION__`) in a partition column is refused (`HF-LOAD-030`), since Delta would store it as `NULL`. Changing the list on an existing target rewrites the whole table ([load-types.md](load-types.md#the-standard-load-sequence), step 8). |
| `optimize_command` | Optional: `enabled` (required here, `true` or `false`, `HF-VALIDATION-044`), `where` (map of column → value, partition columns only) and `zorder_by` (list, no partition column). Runs `OPTIMIZE` after the load. Delta refuses other columns, and the run then fails with `HF-LOAD-007` after the data is committed. Each `where` value is one text, number, boolean or date of at most 1024 characters (a list, mapping or null is rejected, `HF-VALIDATION-045`). Columns are quoted as identifiers and values as string literals, so a quote, backslash or comment in them is compared literally; a column the target does not have fails the load with `OPTIMIZE_FAILED`. |
| `custom_selection` | Optional: `enabled` (required here, `true` or `false`, `HF-VALIDATION-048`) and `sql_file` (required when enabled, `HF-VALIDATION-049`). The SQL file's query replaces reading the source table. The file must hold exactly one read-only query (`SELECT`, `WITH`, `VALUES`, `TABLE` or `FROM ... SELECT`; a trailing `;` is allowed). A statement (`INSERT`, `DELETE`, `DROP`, `CREATE`, `SET`, ...) is refused before it runs with `CUSTOM_SELECTION_NOT_A_QUERY`; text that does not parse as one query (for example a second statement after a `;`) fails with `CUSTOM_SELECTION_QUERY_FAILED`, and nothing runs either. Every Delta table the query names is read at one version, the source at the pinned one, and a change of any table it reads loads the target again ([load-types.md](load-types.md#full_load), with the limits). A relative path is relative to the project directory. `FULL_LOAD` only. |
| `enforce_schema` | Optional Spark struct: `type: struct` and `fields`. Each field needs all of `name`, `type`, `nullable` (`true` or `false`, `HF-VALIDATION-056`) and `metadata` (a mapping, `{}` for none, `HF-VALIDATION-057`). The target gets only these fields, so list every key, partition and Z-order column too. Types: `string`, `binary`, `boolean`, `byte`, `short`, `integer`, `long`, `float`, `double`, `date`, `timestamp`, `timestamp_ntz` and `decimal(p,s)`, written without a blank, with `1 <= p <= 38` and `0 <= s <= p` (otherwise `HF-VALIDATION-055`). `array`, `map` and `struct` are not accepted. Field names must be unique, compared case-insensitively as Spark resolves columns (`HF-VALIDATION-114`). `nullable: false` refuses `NULL`: a load that would write one fails with `HF-LOAD-005` before the target is written. Values are cast to `type`, which rounds a decimal and cuts a fraction off for a whole number. |

### data_quality_checks

A list of check groups. Every feed needs at least one: a feed without
`data_quality_checks`, or with an empty list, fails validation (`HF-VALIDATION-066`,
`HF-VALIDATION-067`). Each group runs its checks on one column of the feed's source
(`PRE_LOAD`, before any feed loads) or of its target (`POST_LOAD`, after all feeds
loaded). A `PRE_LOAD` group whose source is another feed's target needs that table to
exist before the run, so use `POST_LOAD` for such feeds.

| Key | Required | Rule |
|---|---|---|
| `check_group_identifier` | yes | Id of the group, unique in its feed file. |
| `description` | yes | Free text. |
| `run_type` | yes | `PRE_LOAD` or `POST_LOAD`. |
| `column` | yes | Column the checks apply to (for `custom_check` only a label). Its letter case does not matter, unless `spark.sql.caseSensitive` is on. |
| `dependency_datasets` | no | Tables, as `schema.table`, that must exist before the checks of the group run; a missing one makes `run()` raise `HF-DATA-QUALITY-009`. It does not change the order of loads (use `depends_on`). Empty or null means none. |
| `checks` | yes | List of checks below. |

| Check | Parameters |
|---|---|
| `null_check` | `threshold` (optional) |
| `not_blank_check` | `threshold` (optional) |
| `duplicate_check` | `threshold` (optional) |
| `range_check` | `range` with `from_inc`, `to_exc` and, for dates and timestamps, `spark_timestamp_format`; `threshold` (optional) |
| `custom_check` | `sql_query_full_dataset`, `sql_query_fail_dataset`, `threshold` (optional) |

`threshold` is the tolerated fraction of failing rows (`0.1` = 10%), at least 0 and below 1
(`HF-VALIDATION-094`). Without it, one failing row fails the check. Unknown parameters are rejected.

Both bounds of a `range` must have the same type: two whole numbers, two decimals (`0.0` and `10.5`,
not `0` and `10.5`) or two texts (`HF-VALIDATION-102`). Write dates in quotes (`HF-VALIDATION-088`)
and give `spark_timestamp_format` with them (`HF-VALIDATION-091`).

How each check reads its data and counts rows:

- Every check except `custom_check` reads exactly the feed's source (`PRE_LOAD`) or
  target (`POST_LOAD`) table, by its full identifier: `catalog` (when set), every
  `namespace` part and `name`, the same table the load reads or writes. No other table
  is tried, and `environment` does not change which table is read. A missing table, or a
  missing namespace or catalog, raises `HF-DATA-QUALITY-010`.
- The `null_check`, `not_blank_check` and `range_check` of all groups on one table share one
  scan of it, when the run pinned its version. `duplicate_check` and `custom_check` run
  their own queries.
- `duplicate_check`: every row whose value occurs more than once fails, the first one included.
  NULL is not a duplicate (use `null_check`).
- `not_blank_check`: a value is blank when it is empty or made only of Unicode
  `White_Space` characters: tab, line feed, vertical tab, form feed, carriage return,
  space, U+0085, U+00A0, U+1680, U+2000 to U+200A, U+2028, U+2029, U+202F, U+205F and
  U+3000. NULL is not blank (use `null_check`).
- `range_check` with `spark_timestamp_format`: the format describes the bounds and the
  text values of a STRING column. A DATE, TIMESTAMP or TIMESTAMP_NTZ column is compared
  as the point in time it holds (a date is its midnight); its values are not parsed with
  the format. A text value that does not match the format fails.
- `range_check` with numeric bounds: a DECIMAL column is compared with the bounds as the
  exact decimals written in YAML (`0.1` is 0.1, not the nearest binary double). A STRING
  column is read as a number (DOUBLE); a value that is not a number fails. NULL never
  fails a `range_check`.
- `custom_check`: total rows are the rows of `sql_query_full_dataset`, failing rows the
  rows of `sql_query_fail_dataset`. Failing rows always count: with an empty full dataset
  and failing rows the check fails (100% failed). When the fail query returns more rows
  than the full query, the check fails, `passed_rows` is 0 and `fail_pct` is 100. A query
  that fails to analyse or to run raises `HF-DATA-QUALITY-012`. Each must be exactly one
  read-only query, as for `custom_selection`: a statement (`INSERT`, `DELETE`, `DROP`,
  `CREATE`, `SET`, ...) raises `HF-DATA-QUALITY-018` before anything runs. A second
  statement after a `;`, or a statement that starts like a query (`WITH ... DELETE`), does
  not parse as one query: it raises `HF-DATA-QUALITY-012`, and nothing runs either.
- Any other Spark error while a check runs raises `HF-DATA-QUALITY-013`, with the Spark
  error as its cause.
