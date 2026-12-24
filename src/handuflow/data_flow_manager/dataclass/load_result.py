"""Load result definitions for handu-flow."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass(slots=True)
class LoadResult:
    """Standardized result returned by a load strategy.

    ``source_version`` is the source Delta version the load pinned (``V``; -1 for
    a source without a Delta version). ``target_version`` is the target's Delta
    version after the load, including its maintenance (``None`` when there is no
    target). ``load_mode`` says what the load did: ``INITIAL``, ``INCREMENTAL``,
    ``SNAPSHOT_COMPARISON``, ``RELOAD`` (FULL_LOAD of a changed source) or
    ``UNCHANGED``.

    The lease fields (C30) describe the run's lease on the target: ``lease_epoch``
    (None without a lease), ``lease_waited_seconds`` (how long the acquire
    waited), ``lease_taken_over_from`` (the run id of an expired holder this run
    took over) and ``lease_commits`` (the fenced commits this load made).
    """

    success: bool

    load_type: str

    started_at: datetime
    completed_at: datetime

    records_read: int = 0
    records_written: int = 0
    records_updated: int = 0
    records_inserted: int = 0
    records_deleted: int = 0
    records_rejected: int = 0

    error_message: str | None = None

    source_version: int | None = None
    target_version: int | None = None
    load_mode: str | None = None

    lease_epoch: int | None = None
    lease_waited_seconds: float = 0.0
    lease_taken_over_from: str | None = None
    lease_commits: int = 0

    @property
    def duration_seconds(self) -> float:
        """Return the total load execution duration in seconds."""
        return (self.completed_at - self.started_at).total_seconds()
