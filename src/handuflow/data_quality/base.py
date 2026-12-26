from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from typing import Any, NoReturn

from pyspark.errors import AnalysisException
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from ..data_flow_manager.run_snapshot import TableKind, TableReplacedWhileRead, observe_table
from ..data_flow_manager.single_query import NotAQuery, single_query
from ..dataclasses.run_snapshot import PinnedTable
from ..platform.configurator.dataclasses.context import ConfigurationContext
from ..platform.exceptions.base import HanduflowError
from ..platform.exceptions.definition import ErrorDefinition
from ..platform.exceptions.domains.data_quality import DataQualityError
from ..platform.exceptions.errors.data_quality import DataQualityErrors
from .dataclass import CheckObj
from .dataclass.result import CheckResult

# Spark error conditions meaning "this identifier names no table": the table, its
# namespace or its catalog does not exist, or the namespace has more parts than the
# catalog supports (so it cannot exist there).
_TABLE_NOT_FOUND_CONDITIONS = (
    "TABLE_OR_VIEW_NOT_FOUND",
    "SCHEMA_NOT_FOUND",
    "CATALOG_NOT_FOUND",
    "REQUIRES_SINGLE_PART_NAMESPACE",
)

# Not registered with the logging module: an application's dictConfig() cannot switch it on.
_SILENT_LOGGER = logging.Logger("handuflow.data_quality.silent")
_SILENT_LOGGER.disabled = True


class BaseDataQualityCheck(ABC):
    """Shared behavior for data quality check implementations."""

    def __init__(
        self,
        check_obj: CheckObj,
        current_check_name: str,
        check_range: dict[str, int | float | str] | None,
        spark_timestamp_format: str | None,
        sql_query_full_dataset: str | None,
        sql_query_fail_dataset: str | None,
        threshold: float | None,
        context: ConfigurationContext,
    ) -> None:
        self.check_obj = check_obj
        self.context = context
        self.current_check_name = current_check_name
        self.check_range = check_range
        self.spark_timestamp_format = spark_timestamp_format
        self.sql_query_full_dataset = sql_query_full_dataset
        self.sql_query_fail_dataset = sql_query_fail_dataset
        self.threshold = threshold

        #: The rows a shared scan already counted for this check (see shared_counts).
        self.counted: tuple[int, int] | None = None
        #: Set while another check plans a shared scan: this check reports its own errors
        #: when it is its turn.
        self.silent = False

    @property
    def _logger(self) -> logging.Logger:
        return _SILENT_LOGGER if self.silent else self.context.logging.logger

    @property
    def _spark(self) -> SparkSession:
        return self.context.spark_config.spark

    def validate(self) -> CheckResult:
        self._logger.info(
            "Running [%s] from [%s] on column [%s] in table [%s]...",
            self.current_check_name,
            self.check_obj.check_group_identifier,
            self.check_obj.column,
            self.check_obj.table_path,
        )

        try:
            return self._validate()
        except HanduflowError:
            raise
        except Exception as exc:  # noqa: BLE001 - re-raised as a DataQualityError
            # A Spark error while the check runs (for example an ANSI cast that
            # fails on a value) must reach the caller as a handu-flow error with
            # the Spark error attached, never as a raw Spark exception.
            self._raise_data_quality_error(
                self._logger,
                DataQualityErrors.CHECK_EXECUTION_FAILED,
                cause=exc,
                check_name=self.current_check_name,
                check_group_identifier=self.check_obj.check_group_identifier,
                table_name=self.check_obj.full_table_path,
            )

    @abstractmethod
    def _validate(self) -> CheckResult:
        """Run the check and return a structured result."""

    def _generate_test_table_df(self) -> DataFrame:
        """Return the table the check runs on: exactly the feed's source or target.

        The table is read by ``check_obj.full_table_path``, the fully qualified
        identifier (catalog when configured, every namespace part and the name)
        that the load manager reads and writes. No other name is tried, so a check
        never reads a same-named table of another catalog or namespace, whatever
        the ``environment`` setting.

        Raises TABLE_NOT_FOUND when the catalog reports that the table does not
        exist (or that its namespace or catalog does not), and CHECK_EXECUTION_FAILED
        when the catalog cannot answer or an existing table cannot be read. The
        Spark error, when there is one, is attached as the cause.
        """
        table_name = self.check_obj.full_table_path
        group = self.check_obj.check_group_identifier

        try:
            exists = bool(self._spark.catalog.tableExists(table_name))
        except Exception as exc:  # noqa: BLE001 - re-raised as a DataQualityError
            condition = (exc.getCondition() or "") if isinstance(exc, AnalysisException) else ""
            not_found = condition.startswith(_TABLE_NOT_FOUND_CONDITIONS) or (
                self._namespace_is_missing()
            )
            self._raise_data_quality_error(
                self._logger,
                DataQualityErrors.TABLE_NOT_FOUND
                if not_found
                else DataQualityErrors.CHECK_EXECUTION_FAILED,
                cause=exc,
                table_name=table_name,
                check_group_identifier=group,
            )

        if not exists:
            self._raise_data_quality_error(
                self._logger,
                DataQualityErrors.TABLE_NOT_FOUND,
                table_name=table_name,
                check_group_identifier=group,
            )

        pin = self.check_obj.pin
        try:
            if pin is not None and pin.version is not None:
                # A DataFrame over a Delta table reads the version that is latest when
                # it executes, so the pinned version must be named explicitly (C18).
                dataframe = (
                    self._spark.read.format("delta")
                    .option("versionAsOf", pin.version)
                    .table(table_name)
                )
            else:
                dataframe = self._spark.table(table_name)
        except Exception as exc:  # noqa: BLE001 - re-raised as a DataQualityError
            self._raise_data_quality_error(
                self._logger,
                DataQualityErrors.CHECK_EXECUTION_FAILED,
                cause=exc,
                table_name=table_name,
                check_group_identifier=group,
            )
        if pin is not None and pin.version is not None and pin.table_id is not None:
            self._verify_pinned_table_id(pin)

        self._logger.debug(
            "Resolved table '%s' for check group '%s'.",
            table_name,
            self.check_obj.check_group_identifier,
        )
        return dataframe

    def _verify_pinned_table_id(self, pin: PinnedTable) -> None:
        """Raise HF-DATA-QUALITY-017 when the table is no longer the pinned table.

        A table dropped and created again under the same name has another Delta
        table id; its version ``pin.version`` is not the version the run pinned.
        """
        try:
            observed = observe_table(self._spark, pin.table_identifier)
            seen_id: str | None = observed.table_id if observed.kind is TableKind.DELTA else None
        except TableReplacedWhileRead:
            seen_id = None
        if seen_id != pin.table_id:
            self._raise_data_quality_error(
                self._logger,
                DataQualityErrors.SOURCE_CHANGED_DURING_CHECK,
                feed_id=self.check_obj.feed_identifier,
                check=self.current_check_name,
                check_group_identifier=self.check_obj.check_group_identifier,
                tables=(pin.display_name,),
                moved_identities=(pin.identity,),
                pinned_version=pin.version,
                pinned_table_id=pin.table_id,
                seen_table_id=seen_id,
                reason="replaced",
            )

    def _namespace_is_missing(self) -> bool:
        """Return True when the catalog says the table's namespace does not exist.

        Some catalogs (for example Spark's JDBC catalog) cannot answer tableExists
        for an identifier their engine does not support and raise instead; their
        namespaceExists still answers. False when the namespace exists, is not
        known, or the catalog cannot answer either: the caller then reports the
        original error as CHECK_EXECUTION_FAILED.
        """
        namespace = self.check_obj.full_namespace_path
        if not namespace:
            return False
        try:
            return not self._spark.catalog.databaseExists(namespace)
        except Exception as exc:  # noqa: BLE001 - only decides how the caller reports
            self._logger.debug("Cannot tell whether namespace '%s' exists: %s", namespace, exc)
            return False

    def _generate_positive_test_table_df_by_query(self) -> DataFrame:

        if not isinstance(self.sql_query_full_dataset, str) or not self.sql_query_full_dataset:
            self._raise_data_quality_error(
                self._logger,
                DataQualityErrors.SQL_QUERY_ERROR,
                check_group_identifier=self.check_obj.check_group_identifier,
            )

        try:
            return single_query(self._spark, self.sql_query_full_dataset)
        except NotAQuery as exc:
            self._raise_data_quality_error(
                self._logger,
                DataQualityErrors.CUSTOM_CHECK_NOT_A_QUERY,
                cause=exc,
                parameter="sql_query_full_dataset",
                starts_with=exc.starts_with,
                check_group_identifier=self.check_obj.check_group_identifier,
            )
        except Exception as exc:
            self._raise_data_quality_error(
                self._logger,
                DataQualityErrors.SQL_QUERY_ERROR,
                cause=exc,
                check_group_identifier=self.check_obj.check_group_identifier,
            )

    def _generate_negative_test_table_df_by_query(self) -> DataFrame:

        if not isinstance(self.sql_query_fail_dataset, str) or not self.sql_query_fail_dataset:
            self._raise_data_quality_error(
                self._logger,
                DataQualityErrors.SQL_QUERY_ERROR,
                check_group_identifier=self.check_obj.check_group_identifier,
            )

        try:
            return single_query(self._spark, self.sql_query_fail_dataset)
        except NotAQuery as exc:
            self._raise_data_quality_error(
                self._logger,
                DataQualityErrors.CUSTOM_CHECK_NOT_A_QUERY,
                cause=exc,
                parameter="sql_query_fail_dataset",
                starts_with=exc.starts_with,
                check_group_identifier=self.check_obj.check_group_identifier,
            )
        except Exception as exc:
            self._raise_data_quality_error(
                self._logger,
                DataQualityErrors.SQL_QUERY_ERROR,
                cause=exc,
                check_group_identifier=self.check_obj.check_group_identifier,
            )

    def _checked_column(self, dataframe: DataFrame) -> str:
        """The table's own name of the check's column, else COLUMN_NOT_FOUND.

        Names match as Spark resolves them: without regard to case, unless
        spark.sql.caseSensitive is on.
        """

        column = self.check_obj.column
        names = dataframe.columns
        if column in names:
            return column
        if (
            isinstance(column, str)
            and str(self._spark.conf.get("spark.sql.caseSensitive", "false")).lower() != "true"
        ):
            same = [name for name in names if name.lower() == column.lower()]
            if len(same) == 1:
                return same[0]
        self._raise_data_quality_error(
            self._logger,
            DataQualityErrors.COLUMN_NOT_FOUND,
            check_identifier=self.check_obj.check_group_identifier,
            table_name=self.check_obj.table_path,
            column=column,
        )

    @staticmethod
    def _column(name: str) -> Column:
        """A top-level column by its exact name (a dot in it does not name a field)."""

        return F.col(f"`{name.replace('`', '``')}`")

    @staticmethod
    def _count_rows(dataframe: DataFrame, failed: Column) -> tuple[int, int]:
        """All rows and those for which ``failed`` is true, from one scan of the table.

        One query also means one state of the table: two scans of a table that has no
        versions could each see other rows.
        """

        row = dataframe.agg(F.count(F.lit(1)), F.count_if(failed)).first()
        if row is None:
            raise RuntimeError("an aggregate without groups returned no row")
        return int(row[0]), int(row[1])

    def _count_query_rows(self, dataframe: DataFrame) -> int:
        """Count the rows of a custom_check query, mapping a failure to SQL_QUERY_ERROR.

        ``spark.sql`` only analyses a query; it runs when its rows are counted, so
        an error raised while it runs (for example an ANSI cast of a bad value) is
        reported like an analysis error, with the Spark error as the cause.
        """
        try:
            return dataframe.count()
        except Exception as exc:  # noqa: BLE001 - re-raised as a DataQualityError
            self._raise_data_quality_error(
                self._logger,
                DataQualityErrors.SQL_QUERY_ERROR,
                cause=exc,
                check_group_identifier=self.check_obj.check_group_identifier,
            )

    def _build_result(self, *, total_rows: int, failed_rows: int) -> CheckResult:
        """Return the check's result for ``total_rows`` rows of which ``failed_rows`` fail.

        The failing rows always count. Only custom_check can report more failing
        rows than rows in total (its failing rows come from a second query that
        is not a subset of the first); the counts are then bounded so that they
        still describe rows: passed_rows is never negative and both percentages
        stay within 0..100. A check with failing rows and an empty full dataset
        has fail_pct 100.
        """
        if failed_rows > total_rows:
            self._logger.warning(
                "Check [%s] in group [%s]: [%d] failing row(s) but only [%d] row(s) in "
                "the full dataset; the failing rows are not a subset of the full dataset.",
                self.current_check_name,
                self.check_obj.check_group_identifier,
                failed_rows,
                total_rows,
            )
        passed_rows = max(total_rows - failed_rows, 0)
        if total_rows:
            pass_pct = (passed_rows / total_rows) * 100
            fail_pct = min((failed_rows / total_rows) * 100, 100.0)
        else:
            pass_pct = 0.0
            fail_pct = 100.0 if failed_rows else 0.0
        threshold_pct = self.threshold * 100 if self.threshold is not None else 0.0

        is_passed = True
        if fail_pct > 0.0 and threshold_pct == 0.0:
            is_passed = False
        elif fail_pct > threshold_pct:
            is_passed = False

        self._logger.info(
            f"Check [{self.current_check_name}] on table [{self.check_obj.table_path}] : "
            f"{'PASSED' if is_passed else 'FAILED'} !!"
        )

        return CheckResult(
            check_group_identifier=self.check_obj.check_group_identifier,
            description=self.check_obj.description,
            run_type=self.check_obj.run_type,
            check_name=self.current_check_name,
            column=self.check_obj.column,
            table_name=self.check_obj.table_path,
            total_rows=total_rows,
            passed_rows=passed_rows,
            failed_rows=failed_rows,
            pass_pct=pass_pct,
            fail_pct=fail_pct,
            threshold_pct=threshold_pct,
            is_passed=is_passed,
            table_version=self.check_obj.pinned_version,
        )

    @staticmethod
    def _raise_data_quality_error(
        logger: logging.Logger,
        error_definition: ErrorDefinition,
        *,
        cause: Exception | None = None,
        **context: Any,
    ) -> NoReturn:
        error = DataQualityError(error_definition, cause=cause, **context)
        logger.error("[%s] %s", error.code, error.message)
        for key, value in context.items():
            logger.error("  %s: %s", key, value)
        if cause:
            logger.error("  cause: %s", cause)
        raise error

    def handle_unexpected_error(self, exc: Exception) -> NoReturn:
        if isinstance(exc, HanduflowError):
            raise exc

        self._raise_data_quality_error(
            self._logger,
            DataQualityErrors.UNKNOWN,
            check_group_identifier=self.check_obj.check_group_identifier,
            cause=exc,
        )


class RowCheck(BaseDataQualityCheck):
    """A check that decides on every row by itself, so that one scan can serve several."""

    def _validate(self) -> CheckResult:
        dataframe = self._generate_test_table_df()
        total_rows, failed_rows = self.counted or self._count_rows(
            dataframe, self.failed_rows(dataframe)
        )
        return self._build_result(total_rows=total_rows, failed_rows=failed_rows)

    @abstractmethod
    def failed_rows(self, dataframe: DataFrame) -> Column:
        """The condition of a row that fails; raises what is wrong with the check itself."""
