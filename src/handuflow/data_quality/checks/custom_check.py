from __future__ import annotations

from ...data_flow_manager.run_snapshot import guard_custom_check
from ...platform.exceptions.domains.data_quality import DataQualityError
from ...platform.exceptions.errors.data_quality import DataQualityErrors
from ..base import BaseDataQualityCheck
from ..dataclass import CheckResult


class CustomCheck(BaseDataQualityCheck):
    """Count the rows of sql_query_full_dataset and fail the rows of sql_query_fail_dataset.

    The failing rows are always counted, also when the full dataset is empty: a
    failing row fails the check (unless a threshold tolerates it).

    User SQL cannot be pinned to a version, so when the run pinned the feed's
    table the two queries run inside a version sandwich (C18): the table must be
    at its pinned version before and after both queries executed, else
    HF-DATA-QUALITY-017 SOURCE_CHANGED_DURING_CHECK. Other tables the SQL reads
    are not guarded.
    """

    def _validate(self) -> CheckResult:
        pin = self.check_obj.pin
        if pin is None or not pin.is_pinned:
            return self._count_both()
        try:
            return guard_custom_check(
                self._spark,
                [pin],
                self._count_both,
                feed_id=self.check_obj.feed_identifier,
                check=self.current_check_name,
            )
        except DataQualityError as error:
            if error.code == DataQualityErrors.SOURCE_CHANGED_DURING_CHECK.code:
                self._logger.warning(
                    "Check [%s] in group [%s]: %s moved away from its pinned version: %s",
                    self.current_check_name,
                    self.check_obj.check_group_identifier,
                    pin.display_name,
                    error.context.get("moves"),
                )
            raise

    def _count_both(self) -> CheckResult:
        p_dataframe = self._generate_positive_test_table_df_by_query()
        n_dataframe = self._generate_negative_test_table_df_by_query()
        total_rows = self._count_query_rows(p_dataframe)
        failed_rows = self._count_query_rows(n_dataframe)
        return self._build_result(total_rows=total_rows, failed_rows=failed_rows)
