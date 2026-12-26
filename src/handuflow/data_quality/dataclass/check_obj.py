from __future__ import annotations

from dataclasses import dataclass

from ...dataclasses.address import Address
from ...dataclasses.run_snapshot import PinnedTable
from .check import CheckDC


@dataclass
class CheckObj:
    full_file_path: str
    feed_identifier: str
    description: str
    full_table_path: str
    table_path: str
    check_group_identifier: str
    run_type: str
    dependency_datasets: list[str]
    column: str
    checks: list[CheckDC]
    # Fully qualified namespace of the checked table (catalog included when the
    # feed sets one), as the load manager addresses it; "" when unknown.
    full_namespace_path: str = ""
    # The version of the checked table this run pinned (C18): the source pin of
    # the run snapshot for PRE_LOAD, the committed target version for POST_LOAD.
    # None, or an unpinned pin, means the check reads the latest version.
    pin: PinnedTable | None = None
    # The address of the checked table (the feed's source or target).
    table_address: Address | None = None

    @property
    def pinned_version(self) -> int | None:
        return self.pin.version if self.pin is not None else None

    @property
    def pinned_table_id(self) -> str | None:
        return self.pin.table_id if self.pin is not None else None

    def __str__(self) -> str:

        check_list = ""
        idx = 1
        for check in self.checks:
            check_list += f"[{idx}] {check.name}\n"
            idx += 1

        return (
            f"\n\n"
            f"check_group_identifier    = {self.check_group_identifier}\n"
            f"description               = {self.description}\n"
            f"full_file_path            = {self.full_file_path}\n"
            f"feed_identifier           = {self.feed_identifier}\n"
            f"full_table_path           = {self.full_table_path}\n"
            f"full_namespace_path       = {self.full_namespace_path}\n"
            f"table_path                = {self.table_path}\n"
            f"run_type                  = {self.run_type}\n"
            f"column                    = {self.column}\n"
            f"dependency_datasets       = {self.dependency_datasets}\n"
            f"Checklist:\n"
            f"{check_list}\n"
        )
