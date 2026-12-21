from __future__ import annotations

from pyspark.sql import functions as F

from ..base import BaseDataQualityCheck
from ..dataclass import CheckResult
from ...platform.exceptions.errors.data_quality import DataQualityErrors


class RangeCheck(BaseDataQualityCheck):
    """Validate that the values in a specified column fall within a defined range."""

    def _validate(self) -> CheckResult:

        column = self.check_obj.column
        table_name = self.check_obj.table_path
        dataframe = self._generate_test_table_df()

        if column not in dataframe.columns:
            self._raise_data_quality_error(
                self._logger,
                DataQualityErrors.COLUMN_NOT_FOUND,
                check_identifier=self.check_obj.check_group_identifier,
                table_name=table_name,
                column=column,
            )

        check_range = self.check_range or {}
        spark_timestamp_format = self.spark_timestamp_format
        from_inc = check_range.get("from_inc", None)
        to_exc = check_range.get("to_exc", None)
        total_rows = dataframe.count()

        if from_inc is None or to_exc is None:
            self._raise_data_quality_error(
                self._logger,
                DataQualityErrors.INVALID_CHECK_CONFIGURATION,
                check_identifier=self.check_obj.check_group_identifier,
                message="Both 'from_inc' and 'to_exc' must be specified.",
            )

        if spark_timestamp_format is not None:
            timestamp_format = F.lit(spark_timestamp_format)

            # try_to_timestamp returns NULL instead of raising (ANSI mode) on a
            # value that does not match the format: bad data is reported as
            # failed rows, it must not abort the check.
            bounds = (
                dataframe.sparkSession.range(1)
                .select(
                    F.try_to_timestamp(F.lit(str(from_inc)), timestamp_format),
                    F.try_to_timestamp(F.lit(str(to_exc)), timestamp_format),
                )
                .first()
            )

            if bounds is None or bounds[0] is None or bounds[1] is None:
                self._raise_data_quality_error(
                    self._logger,
                    DataQualityErrors.INVALID_CHECK_CONFIGURATION,
                    check_identifier=self.check_obj.check_group_identifier,
                    message=(
                        f"'from_inc' ({from_inc!r}) and 'to_exc' ({to_exc!r}) must "
                        f"match spark_timestamp_format '{spark_timestamp_format}'."
                    ),
                )

            parsed = F.try_to_timestamp(F.col(column).cast("string"), timestamp_format)
            in_range = (parsed >= F.lit(bounds[0])) & (parsed < F.lit(bounds[1]))
            failed_rows = dataframe.filter(
                F.col(column).isNotNull() & ~F.coalesce(in_range, F.lit(False))
            ).count()
        else:
            # Numbers (int or float) are one kind of bound; bool is not a number.
            def kind(value: object) -> type:
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    return float
                return type(value)

            if kind(from_inc) is not kind(to_exc):
                self._raise_data_quality_error(
                    self._logger,
                    DataQualityErrors.INVALID_CHECK_CONFIGURATION,
                    check_identifier=self.check_obj.check_group_identifier,
                    message=(
                        "'from_inc' and 'to_exc' must be of the same type. "
                        f"Received {type(from_inc).__name__} and {type(to_exc).__name__}."
                    ),
                )

            condition = (F.col(column) >= F.lit(from_inc)) & (
                F.col(column) < F.lit(to_exc)
            )
            failed_rows = dataframe.filter(~condition).count()
        return self._build_result(total_rows=total_rows, failed_rows=failed_rows)
