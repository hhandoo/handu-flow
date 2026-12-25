# Security policy

## Supported versions

Security fixes are released for the latest minor version of handu-flow.

| Version | Supported |
|---|---|
| latest release | yes |
| older releases | no |

## Reporting a vulnerability

Please **do not** open a public issue. Report it privately through GitHub:
**Security → Report a vulnerability** on
[hhandoo/handu-flow](https://github.com/hhandoo/handu-flow/security/advisories/new).

Include what is affected, how to reproduce it and the impact you see. You can expect an
acknowledgement within a few working days; fixes are released as a patch version and
credited in the advisory unless you prefer otherwise.

## Scope and practices

- handu-flow runs inside your Spark driver with the permissions of your `SparkSession`;
  it does not open network ports or store credentials.
- Feed YAML, `config.ini` and custom SQL files are trusted input: `custom_selection` and
  `custom_check` run the SQL they contain. Protect these files like code; see
  [What configuration authors can do](#what-configuration-authors-can-do).
- Dependencies are audited with `pip-audit` and the code with `bandit` and CodeQL in
  CI.
- Releases are published from GitHub Actions with PyPI Trusted Publishing, without
  long-lived API tokens. Every third-party action in `.github/workflows` is pinned to a
  full commit SHA (the version is in a comment next to it), so a moved tag or branch
  cannot change the code that runs with publishing rights.

## What configuration authors can do

handu-flow does not sandbox its configuration. Anyone who can write a project's feed
YAML, `config.ini` or SQL files can do whatever the driver's `SparkSession` and operating
system user can do, including:

- **Run any query.** A `custom_selection` SQL file and each `custom_check` query must
  hold exactly one read-only query: handu-flow parses it as a subquery, so a
  statement (`DROP TABLE`, `DELETE`, `INSERT`, `ALTER`, `CREATE VIEW`, `SET`, or a second
  statement after a `;`) is refused before anything runs. The query itself can still
  read any table the session can reach, and call any function Spark offers.
- **Read files.** `custom_selection.sql_file` is read with the driver's file
  permissions. Point it at a file that is not SQL and the parser error, which quotes the
  text, can reach the run's log and the raised error.
- **Shape generated SQL.** Catalog, namespace and table names and the
  `[STAGING_LAYER]` `table_prefix`/`table_suffix` are placed into the SQL text handu-flow
  builds as identifiers. `optimize_command` `where` columns and `zorder_by` columns are
  quoted as identifiers (a backtick is doubled) and `where` values are written as string
  literals (a value with a quote, backslash, `$` or other special character from its
  bytes), so a quote, backslash, backtick or comment in them cannot change the
  `OPTIMIZE` statement; validation accepts only single, bounded `where` values
  (no lists, mappings or YAML alias chains). Table properties handu-flow sets are
  escaped string literals. Treat a malicious name there like SQL injection by the
  author.
- **Choose where logs go and what the retention purge deletes.** `log_directory_name`
  and `log_file_name` decide where log files are written, and `log_retention_days`
  makes the purge delete expired `YYYY/MM/DD` day folders under that log directory
  (keep that directory free of symbolic links into other folders). `[OUTBOUND]
  directory_name` decides where load reports are written.

## What logs and load reports contain

The run log and the [load report](docs/RUN_REPORT.md) name tables, columns and files and contain
the SQL of your checks. Error messages can quote single values, such as a duplicate key. Neither
holds whole rows, the full Spark configuration or environment variables. Both are written with
the permissions of the process, so limit who can read the project folder. The report is a static
page: text from your data cannot run as a script in it, and it makes no network request.

On a host shared with other operating system users, also note that log writes go through
a temporary file under the system temporary directory (`tempfile.gettempdir()`, usually
`/tmp`) before they are moved into place. Those temporary copies are created with the
process umask, so other users may be able to read a copy of the log while it exists.
Run handu-flow under a dedicated user with a private `TMPDIR` and a restrictive umask
(for example `077`) on multi-user machines.
