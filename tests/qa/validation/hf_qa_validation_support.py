"""Support for the configuration-validation QA area (tests/qa/validation).

What this module adds to the shared harness (tests/qa/hf_qa_helpers.py):

- ``ValProject``: a ``Project`` whose config.ini can be replaced by arbitrary text or
  bytes (missing sections, wrong types, BOM, invalid INI), with extra raw files (invalid
  YAML, non-UTF-8 bytes) and symlinks inside the project directory.
- ``capture_catalog`` / ``assert_catalog_unchanged``: the "nothing was modified" oracle.
  Every database of the session catalog, every table in it, and per table: format,
  schema, the complete Delta history (version, operation), the table properties and the
  complete row multiset. Two snapshots are compared field by field, with a readable diff.
  A Delta table's snapshot is reused while its _delta_log is byte-for-byte unchanged
  (same entries, sizes, mtimes), which is what keeps ~250 before/after captures fast.
- ``run_project``: run ``Orchestrator.run()`` and keep either the RunResult or the
  exception, so a test can first check the catalog and then the outcome, without any
  try/except around an assertion.
- ``validation_failures``: run every built-in validation rule on a project directory
  and return the ValidationError raised by each failing rule, so the documented
  HF-VALIDATION code can be asserted (the RunResult does not carry codes).
- ``Names`` and feed builders for one test: unique target/staging databases next to a
  read-only source database shared by a test module.

Expected codes are written in the tests as literal strings copied from
docs/ERROR_CODES.md, never looked up from the handu-flow catalogs.
"""

from __future__ import annotations

import configparser
import copy
import logging
import os
import urllib.parse
from collections import Counter
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from hf_qa_helpers import Project, close_logger, feed_yaml, normalize, unique_tag
from pyspark.sql import SparkSession

from handuflow.orchestrator.run_result import RunResult
from handuflow.platform.configurator import SystemConfigurator
from handuflow.platform.exceptions.domains.validation import ValidationError
from handuflow.platform.validation.validations import VALIDATIONS

# ------------------------------------------------------------------------------ catalog


@dataclass(frozen=True)
class TableSnapshot:
    """Everything about one table that a run could change."""

    format: str
    schema: str
    history: tuple[tuple[int, str], ...]
    properties: tuple[tuple[str, str], ...]
    rows: tuple[tuple[tuple[Any, ...], int], ...]


def _quote(part: str) -> str:
    return "`" + part.replace("`", "``") + "`"


def _delta_log_fingerprint(location: str) -> tuple[tuple[str, int, int], ...] | None:
    """Name, size and mtime of every entry of a local table's _delta_log, or None."""
    parsed = urllib.parse.urlparse(location)
    if parsed.scheme not in ("file", ""):
        return None
    log_dir = Path(urllib.parse.unquote(parsed.path)) / "_delta_log"
    try:
        entries = [(e.name, e.stat()) for e in os.scandir(log_dir)]
    except OSError:
        return None
    return tuple(sorted((name, st.st_size, st.st_mtime_ns) for name, st in entries))


# (identifier, location, _delta_log fingerprint) -> snapshot. Everything a reader of a
# Delta table sees (rows, schema, properties, history) is defined by its transaction
# log, so an unchanged log (same files, sizes and mtimes) at the same location means an
# unchanged table. Any commit adds a log file and misses the cache; non-Delta tables
# are never cached.
_SNAPSHOT_CACHE: dict[tuple[str, str, tuple[tuple[str, int, int], ...]], TableSnapshot] = {}


def snapshot_table(spark: SparkSession, database: str, table: str) -> TableSnapshot:
    identifier = f"{_quote(database)}.{_quote(table)}"
    detail = spark.sql(f"DESCRIBE DETAIL {identifier}").first()
    table_format = str(detail["format"]) if detail is not None else "?"
    cache_key = None
    if table_format == "delta" and detail is not None:
        location = str(detail["location"])
        fingerprint = _delta_log_fingerprint(location)
        if fingerprint is not None:
            cache_key = (identifier, location, fingerprint)
            if cache_key in _SNAPSHOT_CACHE:
                return _SNAPSHOT_CACHE[cache_key]
    history: tuple[tuple[int, str], ...] = ()
    if table_format == "delta":
        history = tuple(
            sorted(
                (int(r["version"]), str(r["operation"]))
                for r in spark.sql(f"DESCRIBE HISTORY {identifier}")
                .select("version", "operation")
                .collect()
            )
        )
    frame = spark.table(identifier)
    counter = Counter(tuple(normalize(v) for v in row) for row in frame.collect())
    properties = tuple(
        sorted(
            (str(r["key"]), str(r["value"]))
            for r in spark.sql(f"SHOW TBLPROPERTIES {identifier}").collect()
        )
    )
    result = TableSnapshot(
        format=table_format,
        schema=frame.schema.simpleString(),
        history=history,
        properties=properties,
        rows=tuple(sorted(counter.items(), key=repr)),
    )
    if cache_key is not None:
        _SNAPSHOT_CACHE[cache_key] = result
    return result


CatalogState = dict[str, dict[str, TableSnapshot]]


def capture_catalog(spark: SparkSession) -> CatalogState:
    """Every database, every table and every table's content in the session catalog."""
    state: CatalogState = {}
    for db_row in spark.sql("SHOW DATABASES").collect():
        database = str(db_row[0])
        tables: dict[str, TableSnapshot] = {}
        for t in spark.sql(f"SHOW TABLES IN {_quote(database)}").collect():
            if t["isTemporary"]:
                continue
            name = str(t["tableName"])
            tables[name] = snapshot_table(spark, database, name)
        state[database] = tables
    return state


def catalog_diff(before: CatalogState, after: CatalogState) -> list[str]:
    problems: list[str] = []
    for database in sorted(set(after) - set(before)):
        problems.append(f"database created: {database} (tables {sorted(after[database])})")
    for database in sorted(set(before) - set(after)):
        problems.append(f"database dropped: {database}")
    for database in sorted(set(before) & set(after)):
        old, new = before[database], after[database]
        for table in sorted(set(new) - set(old)):
            problems.append(f"table created: {database}.{table} ({len(new[table].rows)} rows)")
        for table in sorted(set(old) - set(new)):
            problems.append(f"table dropped: {database}.{table}")
        for table in sorted(set(old) & set(new)):
            a, b = old[table], new[table]
            for aspect in ("format", "schema", "history", "properties", "rows"):
                if getattr(a, aspect) != getattr(b, aspect):
                    problems.append(
                        f"{database}.{table}: {aspect} changed\n"
                        f"    before: {str(getattr(a, aspect))[:600]}\n"
                        f"    after:  {str(getattr(b, aspect))[:600]}"
                    )
    return problems


def assert_catalog_unchanged(before: CatalogState, after: CatalogState, label: str = "") -> None:
    problems = catalog_diff(before, after)
    assert not problems, f"{label} the run modified the catalog:\n  " + "\n  ".join(problems)


# ------------------------------------------------------------------------------ outcome


@dataclass
class Outcome:
    """What Orchestrator.run() did: returned a RunResult, or raised."""

    result: RunResult | None
    error: BaseException | None

    @property
    def rejected(self) -> bool:
        """True when the run did not report success (returned failure or raised)."""
        return self.error is not None or (self.result is not None and not self.result.success)

    def describe(self) -> str:
        if self.error is not None:
            code = getattr(self.error, "code", None)
            cause = getattr(self.error, "cause", None) or self.error.__cause__
            return (
                f"raised {type(self.error).__name__} code={code} {self.error!s} (cause: {cause!r})"[
                    :900
                ]
            )
        return f"returned {self.result!r}"


def run_project(project: Project, spark: SparkSession) -> Outcome:
    """Run the project with Orchestrator.run(); keep the result or the exception."""
    try:
        return Outcome(result=project.run(spark), error=None)
    except Exception as exc:  # noqa: BLE001 - the outcome is asserted by the test
        return Outcome(result=None, error=exc)


def error_cause(error: BaseException | None) -> BaseException | None:
    if error is None:
        return None
    return getattr(error, "cause", None) or error.__cause__


def code_of(error: BaseException | None) -> str | None:
    return getattr(error, "code", None) if error is not None else None


# ------------------------------------------------------------------------------ validation


def validation_failures(root: Path, spark: SparkSession) -> dict[str, ValidationError]:
    """Run every built-in validation rule on ``root``; return rule name -> raised error.

    Raises whatever SystemConfigurator.configure() raises when the project cannot even
    be configured.
    """
    configurator = SystemConfigurator(str(root), spark)
    configurator.configure()
    context = configurator.get_configuration_context()
    failures: dict[str, ValidationError] = {}
    try:
        for validation in VALIDATIONS:
            try:
                validation.validate(context)
            except ValidationError as exc:
                failures[validation.name] = exc
    finally:
        close_logger(context.default.system_name)
    return failures


def failure_codes(failures: dict[str, ValidationError]) -> dict[str, str]:
    return {name: exc.code for name, exc in failures.items()}


# ------------------------------------------------------------------------------ project


def default_config_sections(project: Project) -> dict[str, dict[str, str]]:
    """The config.ini the shared Project writes, as plain dictionaries."""
    return {
        "DEFAULT": {"system_name": project.system_name, "environment": "qa"},
        "STAGING_LAYER": {
            "catalog": "spark_catalog",
            "namespace_comma_separated": project.staging_db,
            "table_prefix": "t_stg__",
            "table_suffix": "__qa",
            "format": "delta",
        },
        "LOGGING": {
            "type": project.log_type,
            "log_directory_name": "logs",
            "log_file_name": "hf_qa",
            "default_log_level": "20",
            "log_retention_days": "7",
        },
    }


def render_ini(sections: dict[str, dict[str, str]]) -> str:
    """config.ini text; a section is written only when present in ``sections``."""
    lines: list[str] = []
    for section, values in sections.items():
        lines.append(f"[{section}]")
        lines.extend(f"{key} = {value}" for key, value in values.items())
        lines.append("")
    return "\n".join(lines)


@dataclass
class ValProject(Project):
    """A Project whose config.ini and raw files can be anything."""

    config_text: str | bytes | None = None
    remove_config: bool = False
    raw_files: dict[str, bytes] = field(default_factory=dict)
    symlinks: dict[str, Path] = field(default_factory=dict)

    def edit_config(self, edit: Callable[[dict[str, dict[str, str]]], None]) -> None:
        sections = copy.deepcopy(default_config_sections(self))
        edit(sections)
        self.config_text = render_ini(sections)

    def write(self) -> Path:
        super().write()
        config_path = self.root / "config.ini"
        if self.config_text is not None:
            if isinstance(self.config_text, bytes):
                config_path.write_bytes(self.config_text)
            else:
                config_path.write_text(self.config_text, encoding="utf-8")
        if self.remove_config and config_path.exists():
            config_path.unlink()
        for relative_path, data in self.raw_files.items():
            path = self.root / relative_path
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
        for relative_path, target in self.symlinks.items():
            link = self.root / relative_path
            link.parent.mkdir(parents=True, exist_ok=True)
            if not link.is_symlink():
                link.symlink_to(target, target_is_directory=target.is_dir())
        return self.root


def config_parses(text: str) -> bool:
    parser = configparser.ConfigParser(interpolation=None)
    try:
        parser.read_string(text)
    except configparser.Error:
        return False
    return True


# ------------------------------------------------------------------------------ names


SOURCE_SCHEMA = "id INT, name STRING"
SOURCE_ROWS = [(1, "a"), (2, "b"), (3, None), (4, "d")]


@dataclass
class Names:
    """Databases of one test: a shared read-only source, unique target and staging."""

    spark: SparkSession
    source_db: str
    tag: str = field(default_factory=unique_tag)

    @property
    def target_db(self) -> str:
        return f"qa_vtgt_{self.tag}"

    @property
    def staging_db(self) -> str:
        return f"qa_vstg_{self.tag}"

    def drop(self) -> None:
        for name in (self.target_db, self.staging_db):
            self.spark.sql(f"DROP DATABASE IF EXISTS {name} CASCADE")

    def project(self, root: Path) -> ValProject:
        return ValProject(root, staging_db=self.staging_db)


def create_shared_source(spark: SparkSession) -> Iterator[str]:
    """A source database with one CDF-enabled Delta table ``src``; dropped afterwards."""
    database = f"qa_vsrc_{unique_tag()}"
    spark.sql(f"CREATE DATABASE {database}")
    spark.sql(
        f"CREATE TABLE {database}.src ({SOURCE_SCHEMA}) USING DELTA "
        "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
    )
    spark.createDataFrame(SOURCE_ROWS, SOURCE_SCHEMA).write.format("delta").mode(
        "append"
    ).saveAsTable(f"{database}.src")
    yield database
    spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


def good_feed(names: Names, feed_id: str = "good_feed", target: str = "good_tgt") -> dict:
    """A valid FULL_LOAD feed: shared src -> target, POST_LOAD null_check on id."""
    return feed_yaml(feed_id, "FULL_LOAD", (names.source_db, "src"), (names.target_db, target))


def set_path(document: dict, dotted: str, value: Any) -> None:
    parts = dotted.split(".")
    node = document
    for part in parts[:-1]:
        node = node[int(part)] if isinstance(node, list) else node[part]
    last = parts[-1]
    if isinstance(node, list):
        node[int(last)] = value
    else:
        node[last] = value


def del_path(document: dict, dotted: str) -> None:
    parts = dotted.split(".")
    node = document
    for part in parts[:-1]:
        node = node[int(part)] if isinstance(node, list) else node[part]
    if isinstance(node, list):
        del node[int(parts[-1])]
    else:
        del node[parts[-1]]


def bad_feed(names: Names, feed_id: str = "bad_feed", target: str = "bad_tgt") -> dict:
    """A valid template for the feed a test then breaks (its own target)."""
    return feed_yaml(feed_id, "FULL_LOAD", (names.source_db, "src"), (names.target_db, target))


# ------------------------------------------------------------------------------ mutations

Mutation = Callable[[dict[str, Any]], None]


def mut_del(path: str) -> Mutation:
    return lambda feed: del_path(feed, path)


def mut_set(path: str, value: Any) -> Mutation:
    return lambda feed: set_path(feed, path, value)


def mut_all(*mutations: Mutation) -> Mutation:
    def apply(feed: dict[str, Any]) -> None:
        for mutation in mutations:
            mutation(feed)

    return apply


def schema_field(name: str = "id", type_: Any = "integer", **extra: Any) -> dict[str, Any]:
    field = {"name": name, "type": type_, "nullable": True, "metadata": {}}
    field.update(extra)
    return field


def struct_schema(*fields: dict[str, Any], type_: Any = "struct") -> dict[str, Any]:
    return {"type": type_, "fields": list(fields)}


def duplicate_first_group(feed: dict[str, Any]) -> None:
    feed["data_quality_checks"].append(dict(feed["data_quality_checks"][0]))


def schema_field_without(key: str) -> dict[str, Any]:
    field = schema_field()
    del field[key]
    return field


def project_with_bad_feed(
    names: Names, root: Path, mutate: Mutation, *, with_good_feed: bool = True
) -> ValProject:
    """good_feed plus bad_feed (mutated) under feed_configuration/sales/.

    ``with_good_feed=False`` leaves only bad_feed: used where a defect lets the run load,
    so each such test loads one feed instead of two (the run time of the folder).
    """
    feed = bad_feed(names)
    mutate(feed)
    project = names.project(root)
    if with_good_feed:
        project.add_feed("sales/good_feed.yml", good_feed(names))
    project.add_feed("sales/bad_feed.yml", feed)
    return project


# ------------------------------------------------------------------------------ checks


def check_rejected_at_validation(
    project: Project,
    spark: SparkSession,
    expected_code: str | None,
    *,
    label: str = "",
) -> Outcome:
    """The documented outcome of an invalid project, and the data-integrity invariant.

    CONFIGURATION.md: "Orchestrator.run() validates the directory, config.ini and every
    feed before it reads any data. [...] a violation stops the run with stage VALIDATION
    and an HF-VALIDATION-* code". README: "An invalid project stops before any data is
    read or written."

    Checked in this order: (1) no database, table, row, property or commit changed;
    (2) run() returned RunResult(success=False, stage=VALIDATION) and raised nothing;
    (3) a separate validation pass reports ``expected_code`` (any HF-VALIDATION code
    when ``expected_code`` is None).
    """
    from handuflow.orchestrator.run_result import RunStage

    before = capture_catalog(spark)
    outcome = run_project(project, spark)
    after = capture_catalog(spark)
    assert_catalog_unchanged(before, after, label)
    assert outcome.error is None, f"{label}: run() {outcome.describe()}"
    assert outcome.result is not None
    assert outcome.result.success is False, f"{label}: {outcome.describe()}"
    assert outcome.result.stage == RunStage.VALIDATION, f"{label}: {outcome.describe()}"
    codes = failure_codes(validation_failures(project.root, spark))
    if expected_code is None:
        assert codes and all(c.startswith("HF-VALIDATION-") for c in codes.values()), codes
    else:
        assert expected_code in codes.values(), f"{label}: expected {expected_code}, got {codes}"
    return outcome


# ------------------------------------------------------------------------------ logging


@dataclass
class RootLoggerState:
    handlers: list[logging.Handler]
    level: int
    propagate: bool


def save_root_logger() -> RootLoggerState:
    root = logging.getLogger()
    return RootLoggerState(list(root.handlers), root.level, root.propagate)


def restore_root_logger(state: RootLoggerState) -> None:
    root = logging.getLogger()
    for handler in list(root.handlers):
        if handler not in state.handlers:
            root.removeHandler(handler)
            handler.close()
    for handler in state.handlers:
        if handler not in root.handlers:
            root.addHandler(handler)
    root.setLevel(state.level)
    root.propagate = state.propagate
