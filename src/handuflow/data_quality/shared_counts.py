"""One scan of a table for all checks that decide row by row.

A group with a null, a blank and a range check on a table read it three times. The first
such check now counts the failing rows of all of them, for every group of the run that
reads the same version of the table. Only for a pinned version: it is the same data
whenever it is read, so each check reports exactly what a scan of its own would.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from .base import RowCheck
from .dataclass import CheckObj

# Checks counted by one query; more would make its plan slow to compile.
CHECKS_PER_SCAN = 50

_Table = tuple[str, int, str]
_Check = tuple[int, int, _Table]


class SharedCounts:
    """The counts of the row checks of ``groups``, filled per table when first asked for."""

    def __init__(
        self,
        groups: Sequence[CheckObj],
        make: Callable[[CheckObj, int], object],
        logger: logging.Logger,
    ) -> None:
        self._groups = groups
        self._make = make
        self._logger = logger
        self._scanned: set[_Table] = set()
        self._counts: dict[_Check, tuple[int, int]] = {}

    def counts(self, feed: CheckObj, position: int) -> tuple[int, int] | None:
        """All rows and the failing ones for this check; None: it has to scan itself."""

        table = _table(feed)
        if table is None:
            return None
        if table not in self._scanned:
            self._scanned.add(table)
            self._scan(table)
        return self._counts.get((id(feed), position, table))

    def _scan(self, table: _Table) -> None:
        checks = [
            (feed, position, check)
            for feed in self._groups
            if _table(feed) == table
            for position in range(len(feed.checks))
            if isinstance(check := self._make(feed, position), RowCheck)
        ]
        if len(checks) < 2:
            return
        dataframe: DataFrame | None = None
        wanted: list[tuple[_Check, Column]] = []
        for feed, position, check in checks:
            check.silent = True
            try:
                if dataframe is None:
                    dataframe = check._generate_test_table_df()  # pyright: ignore[reportPrivateUsage]
                condition = check.failed_rows(dataframe)
                dataframe.select(condition)  # analysis only: an unusable condition stays out
            except Exception as error:  # noqa: BLE001 - the check reports it at its turn
                self._logger.debug("Check %s scans by itself: %s", check.current_check_name, error)
                if dataframe is None:
                    return
                continue
            wanted.append(((id(feed), position, table), condition))
        if dataframe is None:
            return
        for start in range(0, len(wanted), CHECKS_PER_SCAN):
            part = wanted[start : start + CHECKS_PER_SCAN]
            try:
                row = dataframe.agg(
                    F.count(F.lit(1)), *[F.count_if(condition) for _, condition in part]
                ).first()
            except Exception as error:  # noqa: BLE001 - one value one check cannot read
                self._logger.debug("The checks of %s scan by themselves: %s", table[0], error)
                continue
            if row is not None:
                for index, (key, _) in enumerate(part, start=1):
                    self._counts[key] = (int(row[0]), int(row[index]))


def _table(feed: CheckObj) -> _Table | None:
    pin = feed.pin
    if pin is None or pin.version is None or pin.table_id is None:
        return None
    return feed.full_table_path, pin.version, pin.table_id
