"""Support for the data-quality QA area (tests/qa/dq).

What this module adds to the shared harness (tests/qa/hf_qa_helpers.py):

- ``DQProject``: the shared ``Project`` always writes ``environment = qa`` into
  config.ini. The DQ table lookup depends on the environment (``local`` is special in
  ``data_quality/base.py``), so this subclass rewrites that one key. It can also run the
  validation rules and ``DataQualityManager.run`` alone, without loading anything.
- ``group`` / ``check``: data_quality_checks entries in the documented YAML shape.
- An independent oracle: plain-Python failing-row counts and pass/fail decisions for
  every check, computed from rows read back from the table (never from handu-flow code).
- ``capture``: run a callable and keep either its value or the exception it raised, so
  tests can assert on the outcome without wrapping the assertion in try/except.
- ``jdbc_catalog``: registers a second, non-session catalog (Spark's JDBC table catalog
  over an in-memory Derby database). It is the only extra catalog available in this
  environment, and lets the C17 tests have one table name in two catalogs.
"""

from __future__ import annotations

import configparser
import datetime as dt
import math
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from decimal import Decimal
from fractions import Fraction
from pathlib import Path
from typing import Any

import pytest
from hf_qa_helpers import Project, close_logger, normalize, unique_tag
from pyspark.sql import SparkSession

from handuflow.data_quality.dataclass import CheckResult
from handuflow.data_quality.manager import DataQualityManager
from handuflow.platform.configurator import SystemConfigurator
from handuflow.platform.configurator.dataclasses.context import ConfigurationContext
from handuflow.platform.validation import ValidationResult, ValidationRunner

# ------------------------------------------------------------------------------ YAML shapes


def check(name: str, **params: Any) -> dict[str, Any]:
    """One entry of a group's ``checks`` list (CONFIGURATION.md, data_quality_checks)."""
    return {"name": name, **params}


def group(
    identifier: str,
    column: str,
    checks: Sequence[dict[str, Any]],
    *,
    run_type: str = "PRE_LOAD",
    description: str | None = None,
    **extra: Any,
) -> dict[str, Any]:
    """One check group: check_group_identifier, description, run_type, column, checks."""
    return {
        "check_group_identifier": identifier,
        "description": description or f"{identifier} (QA)",
        "run_type": run_type,
        "column": column,
        "checks": [dict(c) for c in checks],
        **extra,
    }


# ------------------------------------------------------------------------------ project


@dataclass
class DQProject(Project):
    """A ``Project`` whose config.ini ``environment`` can be chosen."""

    environment: str = "qa"

    def write(self) -> Path:
        root = super().write()
        config = configparser.ConfigParser(interpolation=None)
        config.read(root / "config.ini", encoding="utf-8")
        config["DEFAULT"]["environment"] = self.environment
        with open(root / "config.ini", "w", encoding="utf-8") as handle:
            config.write(handle)
        return root

    def configure(self, spark: SparkSession) -> ConfigurationContext:
        self.write()
        configurator = SystemConfigurator(str(self.root), spark)
        configurator.configure()
        context = configurator.get_configuration_context()
        assert context is not None
        return context

    def validation_failures(self, spark: SparkSession) -> list[ValidationResult]:
        context = self.configure(spark)
        try:
            return [r for r in ValidationRunner(context).run() if not r.passed]
        finally:
            close_logger(self.system_name)

    def run_checks(
        self, spark: SparkSession, run_type: str = "PRE_LOAD", *, validate: bool = True
    ) -> list[CheckResult]:
        """Configure, (optionally) assert the project passes validation, run one DQ phase."""
        context = self.configure(spark)
        try:
            if validate:
                failed = [r for r in ValidationRunner(context).run() if not r.passed]
                assert not failed, f"QA setup error: the feed does not pass validation: {failed}"
            return DataQualityManager(context).run(run_type)
        finally:
            close_logger(self.system_name)


def by_group(results: Iterable[CheckResult]) -> dict[str, CheckResult]:
    out: dict[str, CheckResult] = {}
    for result in results:
        assert result.check_group_identifier not in out, (
            f"QA setup error: group {result.check_group_identifier} has several checks"
        )
        out[result.check_group_identifier] = result
    return out


# ------------------------------------------------------------------------------ outcomes


@dataclass
class Outcome:
    value: Any = None
    error: BaseException | None = None

    def describe(self) -> str:
        if self.error is None:
            return f"returned {self.value!r}"
        return f"raised {type(self.error).__module__}.{type(self.error).__name__}: {self.error}"


def capture(fn: Callable[[], Any]) -> Outcome:
    """Run ``fn`` and keep its value or its exception (the assertion stays outside)."""
    try:
        return Outcome(value=fn())
    except Exception as error:  # noqa: BLE001 - the test inspects the exception itself
        return Outcome(error=error)


@dataclass
class DQSpy:
    """Records what DataQualityManager.run returned during an Orchestrator run."""

    calls: list[tuple[str, list[CheckResult]]] = field(default_factory=list)

    def results(self, run_type: str) -> list[CheckResult]:
        matching = [results for kind, results in self.calls if kind == run_type]
        assert len(matching) == 1, f"DataQualityManager.run({run_type!r}) calls: {self.calls}"
        return matching[0]


def install_dq_spy(monkeypatch: pytest.MonkeyPatch) -> DQSpy:
    spy = DQSpy()
    original = DataQualityManager.run

    def recording_run(self: DataQualityManager, run_type: str = "PRE_LOAD") -> list[CheckResult]:
        results = original(self, run_type)
        spy.calls.append((run_type, list(results)))
        return results

    monkeypatch.setattr(DataQualityManager, "run", recording_run)
    return spy


# ------------------------------------------------------------------------------ oracle


def expected_pass(failed: int, total: int, threshold: float | int | None) -> bool:
    """README "Data quality checks" / CONFIGURATION.md: ``threshold`` is the tolerated
    fraction of failing rows (0.1 = 10%); without one, any failing row fails the check.

    Exact rational arithmetic on the threshold as written in YAML (its shortest decimal
    form); failing rows with no rows to compare them to can never be "tolerated".
    """
    if failed == 0:
        return True
    if threshold is None or total == 0:
        return False
    return Fraction(failed, total) <= Fraction(str(threshold))


def assert_result(
    result: CheckResult,
    *,
    total: int,
    failed: int,
    threshold: float | int | None = None,
    check_name: str | None = None,
    column: str | None = None,
    run_type: str | None = None,
    table_contains: str | None = None,
    label: str = "",
) -> None:
    """Compare a CheckResult with the oracle's counts and decision (every field)."""
    where = f"{label or result.check_group_identifier}/{result.check_name}"
    got = (result.total_rows, result.failed_rows, result.passed_rows, result.is_passed)
    want = (total, failed, total - failed, expected_pass(failed, total, threshold))
    assert got == want, (
        f"{where}: (total, failed, passed, is_passed) = {got}, expected {want} "
        f"[fail_pct={result.fail_pct}, threshold_pct={result.threshold_pct}]"
    )
    if total:
        assert result.fail_pct == pytest.approx(100 * failed / total), where
        assert result.pass_pct == pytest.approx(100 * (total - failed) / total), where
    assert result.threshold_pct == pytest.approx(100 * (threshold or 0)), where
    if check_name is not None:
        assert result.check_name == check_name, where
    if column is not None:
        assert result.column == column, where
    if run_type is not None:
        assert result.run_type == run_type, where
    if table_contains is not None:
        assert table_contains in result.table_name, (where, result.table_name)


def failing_null(values: Iterable[Any]) -> int:
    """null_check: README "Fails a row when the column is NULL" (NaN is a value)."""
    return sum(1 for v in values if v is None)


def failing_blank(values: Iterable[str | None]) -> int:
    """not_blank_check: README "the column is empty or only whitespace (NULLs are left to
    null_check)". Whitespace = Python's str.isspace() (Unicode White_Space)."""
    return sum(1 for v in values if v is not None and v.strip() == "")


def sql_equal_key(value: Any) -> Any:
    """Spark SQL equality for grouping: NaN = NaN and -0.0 = 0.0 (Spark SQL reference,
    "NaN Semantics"); the shared ``normalize`` implements exactly that."""
    return normalize(value)


def failing_duplicate(values: Sequence[Any]) -> int:
    """duplicate_check: README "the column's value occurs more than once" - every row whose
    (non-NULL) value occurs more than once fails; NULL is no value."""
    counts = Counter(sql_equal_key(v) for v in values if v is not None)
    return sum(1 for v in values if v is not None and counts[sql_equal_key(v)] > 1)


def outside(value: Any, low: Any, high: Any) -> bool:
    """README range_check: "the value is outside [from_inc, to_exc)". NULL has no value."""
    if value is None:
        return False
    if isinstance(value, float) and math.isnan(value):
        return True
    return not (low <= value < high)


def failing_range(values: Iterable[Any], low: Any, high: Any) -> int:
    return sum(1 for v in values if outside(v, low, high))


def as_datetime(value: dt.date | dt.datetime) -> dt.datetime:
    if isinstance(value, dt.datetime):
        return value
    return dt.datetime(value.year, value.month, value.day)


def dec(value: Any) -> Decimal:
    """A YAML number bound as the decimal the author wrote."""
    return Decimal(str(value))


# ------------------------------------------------------------------------------ catalogs


@contextmanager
def jdbc_catalog(spark: SparkSession) -> Iterator[str]:
    """Register a uniquely named JDBC catalog (in-memory Derby) for one test."""
    name = f"qa_lake_{unique_tag()}"
    keys = {
        f"spark.sql.catalog.{name}": (
            "org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTableCatalog"
        ),
        f"spark.sql.catalog.{name}.url": f"jdbc:derby:memory:{name};create=true",
        f"spark.sql.catalog.{name}.driver": "org.apache.derby.iapi.jdbc.AutoloadedDriver",
    }
    for key, value in keys.items():
        spark.conf.set(key, value)
    try:
        yield name
    finally:
        for key in keys:
            spark.conf.unset(key)


def table_exists(spark: SparkSession, name: str) -> bool:
    return bool(spark.catalog.tableExists(name))


def tables_in(spark: SparkSession, database: str) -> list[str]:
    if not spark.catalog.databaseExists(database):
        return []
    return sorted(r["tableName"] for r in spark.sql(f"SHOW TABLES IN {database}").collect())


def unique_ids(prefix: str, count: int) -> list[str]:
    return [f"{prefix}{index}" for index in range(count)]
