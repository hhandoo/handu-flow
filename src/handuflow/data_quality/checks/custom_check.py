from __future__ import annotations

from ..base import BaseDataQualityCheck
from ..dataclass import CheckResult


class CustomCheck(BaseDataQualityCheck):
    """Count the rows of sql_query_full_dataset and fail the rows of sql_query_fail_dataset.

    The failing rows are always counted, also when the full dataset is empty: a
    failing row fails the check (unless a threshold tolerates it).
    """

    def _validate(self) -> CheckResult:
        p_dataframe = self._generate_positive_test_table_df_by_query()
        n_dataframe = self._generate_negative_test_table_df_by_query()
        total_rows = self._count_query_rows(p_dataframe)
        failed_rows = self._count_query_rows(n_dataframe)
        return self._build_result(total_rows=total_rows, failed_rows=failed_rows)
