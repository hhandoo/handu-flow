from __future__ import annotations

from pyspark.sql import Column, DataFrame

from ..base import RowCheck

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


class NotBlankCheck(RowCheck):
    """Fail the rows whose value is blank: empty or only Unicode White_Space.

    NULL values are not blank (they are left to null_check).
    """

    def failed_rows(self, dataframe: DataFrame) -> Column:
        column = self._column(self._checked_column(dataframe))
        return column.cast("string").rlike(BLANK_PATTERN)
