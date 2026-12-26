from __future__ import annotations

from pyspark.sql import Column, DataFrame

from ..base import RowCheck


class NullCheck(RowCheck):
    """Validate that null values in a column are within configured limits."""

    def failed_rows(self, dataframe: DataFrame) -> Column:
        return self._column(self._checked_column(dataframe)).isNull()
