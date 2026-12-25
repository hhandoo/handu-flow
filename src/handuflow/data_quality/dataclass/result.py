# models/result.py

from dataclasses import dataclass


@dataclass
class CheckResult:
    check_group_identifier: str
    description: str
    run_type: str
    check_name: str
    column: str
    table_name: str
    total_rows: int
    passed_rows: int
    failed_rows: int
    pass_pct: float
    fail_pct: float
    threshold_pct: float
    is_passed: bool
    # The Delta version of the checked table the check read; None when it read
    # the latest version (no run snapshot, or the table cannot be pinned).
    table_version: int | None = None
    # The feed the check belongs to (group identifiers may repeat across feeds).
    feed_identifier: str | None = None
