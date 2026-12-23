from __future__ import annotations

from pyspark.sql import functions as F

from ...platform.exceptions.errors.data_quality import DataQualityErrors
from ..base import BaseDataQualityCheck
from ..dataclass import CheckResult

# A value is blank when it is empty or made only of Unicode White_Space characters
# (the Unicode Character Database property): tab, line feed, vertical tab, form
# feed, carriage return, space, NEXT LINE, NO-BREAK SPACE, OGHAM SPACE MARK,
# U+2000..U+200A, LINE SEPARATOR, PARAGRAPH SEPARATOR, NARROW NO-BREAK SPACE,
# MEDIUM MATHEMATICAL SPACE and IDEOGRAPHIC SPACE. The set is listed explicitly
# (Java regex syntax, as Spark's rlike uses) so it does not depend on regex flags.
UNICODE_WHITE_SPACE = (
    r"\t\n\x{0B}\f\r \x{85}\x{A0}\x{1680}\x{2000}-\x{200A}"
    r"\x{2028}\x{2029}\x{202F}\x{205F}\x{3000}"
)
BLANK_PATTERN = rf"^[{UNICODE_WHITE_SPACE}]*\z"


class NotBlankCheck(BaseDataQualityCheck):
    """Fail the rows whose value is blank: empty or only Unicode White_Space.

    NULL values are not blank (they are left to null_check).
    """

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
        total_rows = dataframe.count()
        failed_rows = dataframe.filter(F.col(column).cast("string").rlike(BLANK_PATTERN)).count()
        return self._build_result(total_rows=total_rows, failed_rows=failed_rows)
