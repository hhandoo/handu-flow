from __future__ import annotations

from pyspark.sql import functions as F

from ..base import BaseDataQualityCheck
from ..dataclass import CheckResult


class DuplicateCheck(BaseDataQualityCheck):
    """Fail every row whose value another row has too; NULL is never a duplicate."""

    def _validate(self) -> CheckResult:
        dataframe = self._generate_test_table_df()
        column = self._checked_column(dataframe)

        # Counted per value first (on the map side too), so a value that very many rows
        # share does not send those rows to one task, as a join on the value did.
        rows = F.col("rows")
        counted = (
            dataframe.groupBy(self._column(column).alias("value"))
            .agg(F.count(F.lit(1)).alias("rows"))
            .agg(
                F.sum(rows),
                F.sum(F.when(F.col("value").isNotNull() & (rows > 1), rows)),
            )
            .first()
        )
        total_rows, failed_rows = (counted[0], counted[1]) if counted is not None else (0, 0)

        # The sums are NULL for a table without rows, or without duplicates.
        return self._build_result(
            total_rows=int(total_rows or 0),
            failed_rows=int(failed_rows or 0),
        )
