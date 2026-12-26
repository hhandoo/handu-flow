"""What the restore calls return."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from .table_state import TableState

# Events that decide what may happen next, and the ones that are only a record.
STARTED = "STARTED"
COMPLETED = "COMPLETED"
ROLLED_BACK = "ROLLED_BACK"
INCOMPLETE = "INCOMPLETE"
UNDO_STARTED = "UNDO_STARTED"
UNDONE = "UNDONE"
HOLD_RELEASED = "HOLD_RELEASED"
NO_OP = "NO_OP"
REFUSED = "REFUSED"

UNFINISHED = frozenset({STARTED, INCOMPLETE, UNDO_STARTED})
RECORD_ONLY = frozenset({NO_OP, REFUSED})


@dataclass(frozen=True, slots=True)
class RestorePointFeed:
    """A feed's target as the run that made the restore point left it."""

    feed_id: str
    load_type: str
    target: str
    state: TableState

    @property
    def version(self) -> int:
        """The Delta version of the target."""

        return self.state.version


@dataclass(frozen=True, slots=True)
class RestorePoint:
    """The targets of all feeds at the end of one run.

    ``failed_checks`` counts the post-load checks that failed in it: the data was loaded, but
    was not as wanted.
    """

    restore_point_id: str
    created_at: datetime
    run_id: str
    failed_checks: int
    feeds: tuple[RestorePointFeed, ...]


@dataclass(frozen=True, slots=True)
class RestoreCheck:
    """Whether a restore point can be restored now; ``problems`` says why not."""

    restore_point_id: str
    restorable: bool
    problems: tuple[str, ...] = ()
    #: Every table is in the recorded state already, so a restore would change nothing.
    already_restored: bool = False
    #: Loads that will probably fail after the restore; they do not stop it.
    warnings: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class RestoredTable:
    """One table of a restore.

    ``status``: ``RESTORED``, ``UNCHANGED`` (it was in that state), ``SKIPPED`` (the table is
    gone and no feed writes it any more), ``PENDING`` or ``FAILED``. ``state`` is the wanted
    state and ``previous`` the one before the restore. ``error`` says why it failed.
    """

    feed_id: str
    target: str
    status: str
    state: TableState | None = None
    previous: TableState | None = None
    error: str | None = None


@dataclass(frozen=True, slots=True)
class RestoreResult:
    """What restore() and undo_restore() did.

    ``status``: ``COMPLETED``, ``NO_OP`` (nothing had to change) or ``UNDONE``. With
    ``runs_held`` True, run() loads nothing until release_restore_hold().
    ``feeds_not_covered`` are configured feeds the restore point does not know; their targets
    were left alone. ``warnings`` name loads that will probably fail when runs load again.
    """

    execution_id: str
    restore_point_id: str | None
    status: str
    runs_held: bool
    tables: tuple[RestoredTable, ...] = ()
    feeds_not_covered: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class RestoreEvent:
    """One line of the restore history."""

    sequence: int
    event_time: datetime
    event: str
    execution_id: str
    restore_point_id: str | None
    runs_held: bool
    held_before: bool
    initiated_by: str
    message: str | None = None
    tables: tuple[RestoredTable, ...] = ()

    @property
    def unfinished(self) -> bool:
        return self.event in UNFINISHED
