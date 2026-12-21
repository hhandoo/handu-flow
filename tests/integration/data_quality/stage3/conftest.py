"""Fixtures for the stage 3 (pre-load data quality) contract tests.

Tests use the session-wide Hive-enabled ``spark`` fixture from tests/conftest.py.
Each test module gets its own database, so tables never clash with other tests.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from typing import Any

import pytest
import yaml
from hf_dq_helpers import CONFIG, LOGGER_PREFIX
from pyspark.sql import SparkSession

from handuflow.data_quality.dataclass import CheckDC, CheckObj
from handuflow.platform.configurator import ConfigurationContext, SystemConfigurator


@pytest.fixture(autouse=True)
def isolate_loggers() -> Iterator[None]:
    """Remove the loggers a test created, so handlers never leak between tests."""

    yield

    manager = logging.Logger.manager
    for name in [name for name in manager.loggerDict if name.startswith(LOGGER_PREFIX)]:
        logger = logging.getLogger(name)
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            handler.close()
        del manager.loggerDict[name]


@pytest.fixture(scope="module")
def database(spark: SparkSession) -> Iterator[str]:
    """Create a database for this test module and drop it afterwards."""

    name = f"hf_dq_{uuid.uuid4().hex[:10]}"
    spark.sql(f"CREATE DATABASE {name}")
    yield name
    spark.sql(f"DROP DATABASE IF EXISTS {name} CASCADE")


@pytest.fixture
def make_table(spark: SparkSession, database: str) -> Callable[..., str]:
    """Return a factory that writes rows to a new table and returns its name."""

    def _make_table(rows: list[tuple[Any, ...]], schema: str, name: str | None = None) -> str:
        table = name or f"t_{uuid.uuid4().hex[:10]}"
        dataframe = spark.createDataFrame(rows, schema)
        dataframe.write.mode("overwrite").saveAsTable(f"{database}.{table}")
        return table

    return _make_table


@pytest.fixture
def make_hf_dir(tmp_path: Path) -> Callable[..., Path]:
    """Return a factory that writes a handu-flow directory with the given feeds."""

    def _make_hf_dir(feeds: Mapping[str, Any], *, environment: str = "local") -> Path:
        root = tmp_path / f"hf_{uuid.uuid4().hex[:6]}"
        root.mkdir()
        system_name = f"{LOGGER_PREFIX}{uuid.uuid4().hex[:12]}"
        (root / "config.ini").write_text(
            CONFIG.format(system_name=system_name, environment=environment), encoding="utf-8"
        )
        for relative, content in feeds.items():
            path = root / "feed_configuration" / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            text = content if isinstance(content, str) else yaml.safe_dump(content)
            path.write_text(text, encoding="utf-8")
        return root

    return _make_hf_dir


@pytest.fixture
def configure(spark: SparkSession) -> Callable[[Path], ConfigurationContext]:
    """Run stage 1 on a directory with the real Spark session."""

    def _configure(hf_dir: Path) -> ConfigurationContext:
        context = SystemConfigurator(str(hf_dir), spark).configure()
        assert context is not None
        return context

    return _configure


@pytest.fixture
def context(
    make_hf_dir: Callable[..., Path],
    configure: Callable[[Path], ConfigurationContext],
) -> ConfigurationContext:
    """A configured context with no feeds, for running check classes directly."""

    return configure(make_hf_dir({}))


@pytest.fixture
def run_check(
    context: ConfigurationContext,
    database: str,
) -> Callable[..., Any]:
    """Run one check class directly on a table, the way the manager would call it."""

    def _run_check(
        check_cls: type,
        table: str,
        column: str,
        *,
        name: str = "",
        check_range: dict[str, Any] | None = None,
        spark_timestamp_format: str | None = None,
        sql_query_full_dataset: str | None = None,
        sql_query_fail_dataset: str | None = None,
        threshold: float | None = None,
        other_checks_first: list[CheckDC] | None = None,
        on_context: ConfigurationContext | None = None,
    ) -> Any:
        check = CheckDC(
            name=name or check_cls.__name__,
            check_range=check_range,
            spark_timestamp_format=spark_timestamp_format,
            sql_query_full_dataset=sql_query_full_dataset,
            sql_query_fail_dataset=sql_query_fail_dataset,
            threshold=threshold,
        )
        check_obj = CheckObj(
            full_file_path="feed.yml",
            feed_identifier="orders",
            description="group description",
            full_table_path=f"`spark_catalog`.`{database}`.`{table}`",
            table_path=f"`{database}`.`{table}`",
            check_group_identifier="orders_dq",
            run_type="PRE_LOAD",
            dependency_datasets=[],
            column=column,
            checks=[*(other_checks_first or []), check],
        )
        validator = check_cls(
            check_obj,
            check.name,
            check_range,
            spark_timestamp_format,
            sql_query_full_dataset,
            sql_query_fail_dataset,
            threshold,
            on_context or context,
        )
        return validator.validate()

    return _run_check
