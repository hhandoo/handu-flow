from __future__ import annotations

import math
from decimal import Decimal

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    TimestampNTZType,
    TimestampType,
)

from ...platform.exceptions.errors.data_quality import DataQualityErrors
from ..base import RowCheck


class RangeCheck(RowCheck):
    """Validate that the values in a specified column fall within a defined range."""

    def failed_rows(self, dataframe: DataFrame) -> Column:
        column = self._checked_column(dataframe)
        check_range = self.check_range or {}
        spark_timestamp_format = self.spark_timestamp_format
        from_inc = check_range.get("from_inc", None)
        to_exc = check_range.get("to_exc", None)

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
                    # As a number: a Python datetime does not keep which of the two passes
                    # through an hour is meant when the clocks go back.
                    # An instant also where spark.sql.timestampType is TIMESTAMP_NTZ.
                    *(
                        F.unix_micros(
                            F.try_to_timestamp(F.lit(str(bound)), timestamp_format).cast(
                                "timestamp_ltz"
                            )
                        )
                        for bound in (from_inc, to_exc)
                    )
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

            parsed = self._as_timestamp(dataframe, column, timestamp_format)
            condition = (parsed >= F.timestamp_micros(F.lit(bounds[0]))) & (
                parsed < F.timestamp_micros(F.lit(bounds[1]))
            )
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

            value = self._comparable_value(dataframe, column, from_inc)
            condition = (value >= self._bound(dataframe, column, from_inc)) & (
                value < self._bound(dataframe, column, to_exc)
            )
        return self._column(column).isNotNull() & ~F.coalesce(condition, F.lit(False))

    @classmethod
    def _as_timestamp(cls, dataframe: DataFrame, column: str, timestamp_format: Column) -> Column:
        """Return the column as a TIMESTAMP to compare with the parsed bounds.

        DATE, TIMESTAMP and TIMESTAMP_NTZ columns already hold a point in time and
        are compared as they are (a date is its midnight): spark_timestamp_format
        describes the bounds, not the stored value. Any other column holds text
        that is parsed with the format; a value that does not match it becomes
        NULL and fails the check.
        """
        data_type = dataframe.schema[column].dataType
        if isinstance(data_type, (DateType, TimestampType, TimestampNTZType)):
            return cls._column(column).cast("timestamp")
        return F.try_to_timestamp(cls._column(column).cast("string"), timestamp_format)

    @staticmethod
    def _is_number(value: object) -> bool:
        return isinstance(value, (int, float)) and not isinstance(value, bool)

    @classmethod
    def _comparable_value(cls, dataframe: DataFrame, column: str, bound: object) -> Column:
        """Return the column in the form it is compared with numeric bounds in.

        A text column checked against numeric bounds is read as a number with
        try_cast: a value that is not a number cannot be inside the range, so it
        becomes NULL and fails the check instead of aborting it (ANSI cast).
        """
        data_type = dataframe.schema[column].dataType
        if cls._is_number(bound) and isinstance(data_type, StringType):
            return cls._column(column).try_cast("double")
        return cls._column(column)

    @staticmethod
    def _bound(dataframe: DataFrame, column: str, bound: object) -> Column:
        """Return a bound as a literal of a type that compares exactly with the column.

        A float bound compared with a DECIMAL column would make Spark compare both
        as DOUBLE, which rounds high-precision decimals onto the bound; the bound
        is therefore the exact decimal it was written as (``repr`` of the float,
        for example 0.1 -> Decimal('0.1')). Infinite and NaN bounds have no
        decimal form and stay DOUBLE.
        """
        data_type = dataframe.schema[column].dataType
        if isinstance(bound, float) and math.isfinite(bound) and isinstance(data_type, DecimalType):
            return F.lit(Decimal(repr(bound)))
        return F.lit(bound)
