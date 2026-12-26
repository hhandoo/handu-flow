"""Creates restore points, restores them, undoes a restore and holds the runs meanwhile.

A restore takes the lease on the restore history and on every table it may change, in the same
sorted order as a run, so it never overlaps a run or another restore. It checks every table
before it changes the first one. Its first event puts the runs on hold and says how to get
back; only its last event says that it finished. A process that dies in between therefore
leaves the runs on hold, and ``restore()`` or ``undo_restore()`` starts from the tables as
they are.
"""

from __future__ import annotations

import getpass
import socket
import threading
import uuid
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

from .. import __version__
from ..data_flow_manager.dataclass.load_manifest import LoadManifest
from ..data_flow_manager.lease import RunLeases, check_lease_supported
from ..data_flow_manager.load_manager import LoadManager
from ..data_flow_manager.run_snapshot import (
    TableKind,
    address_identity,
    observe_table,
    session_catalogs,
)
from ..dataclasses.address import Address, quote_identifier
from ..platform.configurator.dataclasses.context import ConfigurationContext
from ..platform.exceptions import DataFlowError, HanduflowError, RestoreError, RestoreErrors
from .models import (
    COMPLETED,
    HOLD_RELEASED,
    INCOMPLETE,
    NO_OP,
    RECORD_ONLY,
    REFUSED,
    ROLLED_BACK,
    STARTED,
    UNDO_STARTED,
    UNDONE,
    RestoreCheck,
    RestoredTable,
    RestoreEvent,
    RestorePoint,
    RestorePointFeed,
    RestoreResult,
)
from .progress import feeds_that_would_append_again, progress_problem
from .store import RestoreStore
from .table_state import (
    TableState,
    is_in_state,
    read_state,
    reason_of,
    restore_problem,
    restore_table,
)

# Tables looked at or restored at the same time. Below MAX_PARALLEL_RENEWALS of the leases: a
# renewal waits while its table is restored, and must leave workers for the other leases.
_PARALLEL = 6


class RestoreManager:
    """The restore points and restores of the system a configuration describes."""

    def __init__(self, context: ConfigurationContext) -> None:
        self._context = context
        self._spark = context.spark_config.spark
        self._logger = context.logging.logger
        self._store = RestoreStore(context)

    # -------------------------------------------------------------- runs

    def hold(self) -> str | None:
        """Why runs are on hold; None when they are not.

        A run asks while it holds the leases of its targets. A restore holds them from before
        its first event until after its last one, so a run that has them sees what it left.
        """

        state = self._store.state()
        if state is None or not state.runs_held:
            return None
        if state.event in (ROLLED_BACK, UNDONE):  # the hold is that of an earlier restore
            state = restore_in_force(self._store.events()) or state
        what = f"restore point {state.restore_point_id}, execution {state.execution_id}"
        if state.unfinished:
            return (
                f"a restore did not finish ({what}). Call restore() or undo_restore() to bring "
                "the tables into one state"
            )
        return (
            f"the tables were restored ({what}). Check them, and correct the source if it was "
            "the cause, then call release_restore_hold()"
        )

    def create_point(
        self, manifests: Sequence[LoadManifest], leases: RunLeases | None, failed_checks: int
    ) -> RestorePoint:
        """Record the state of every target. The run still holds its leases."""

        def feed(manifest: LoadManifest) -> RestorePointFeed:
            target = self._qualified(manifest.target_address)
            return RestorePointFeed(
                feed_id=manifest.feed_meta.unique_identifier,
                load_type=manifest.load_type,
                target=target,
                state=read_state(self._spark, target),
            )

        feeds = _all(_each(manifests, feed))
        # Read from the log of each target: a lost lease may not have been noticed yet, and the
        # run that took it over may have written the target before its state was read.
        _all(_each(list(leases or ()), lambda lease: lease.check_unfenced_step("restore point")))
        point = RestorePoint(
            restore_point_id=f"HFRP-{uuid.uuid4()}",
            created_at=datetime.now(UTC),
            run_id=self._context.run_id,
            failed_checks=failed_checks,
            feeds=tuple(feeds),
        )
        self._store.add_point(point, __version__)
        self._logger.info(
            "Restore point %s: the state of %d target(s) after this run.",
            point.restore_point_id,
            len(feeds),
        )
        return point

    def _qualified(self, address: Address) -> str:
        """The table with its catalog: the current one may be another at the restore."""

        identity = address_identity(address, session_catalogs(self._spark))
        if address.catalog is None and len(identity[1]) == len(address.namespace):
            return f"{quote_identifier(identity[0])}.{address.table_identifier}"
        return address.table_identifier

    # -------------------------------------------------------------- reading

    def points(self) -> list[RestorePoint]:
        return self._store.points()

    def history(self) -> list[RestoreEvent]:
        return self._store.events()

    def check(self, restore_point_id: str) -> RestoreCheck:
        """Whether the restore point can be restored now. Changes nothing."""

        point = self._point(restore_point_id)
        configured = self._configured_targets()
        tables = self._look(point.feeds, configured)
        problems = [
            *_not_of_this_project(point, configured),
            *self._appended_again(point, tables, configured),
        ]
        warnings = () if problems else self._warnings(point, tables, configured)
        return self._checked(point, [*problems, *tables], warnings)

    def _appended_again(
        self,
        point: RestorePoint,
        tables: Sequence[RestoredTable],
        configured: dict[str, LoadManifest] | None,
    ) -> list[RestoredTable]:
        known = {feed.target.lower() for feed in point.feeds}
        others = {
            target: (
                manifest.feed_meta.unique_identifier,
                manifest.load_type,
                self._qualified(manifest.source_address),
            )
            for target, manifest in (configured or {}).items()
            if target not in known
        }
        return feeds_that_would_append_again(self._spark, tables, others)

    def _warnings(
        self,
        point: RestorePoint,
        tables: Sequence[RestoredTable],
        configured: dict[str, LoadManifest] | None,
    ) -> tuple[str, ...]:
        """Feeds whose next load will probably fail after the restore."""

        going_back = {table.target.lower() for table in tables if table.status == "PENDING"}
        known = {feed.target.lower() for feed in point.feeds}

        def look(feed: RestorePointFeed) -> str | None:
            manifest = (configured or {}).get(feed.target.lower())
            if manifest is None or manifest.load_type == "FULL_LOAD":
                return None
            source = self._qualified(manifest.source_address)
            if feed.target.lower() not in going_back or source.lower() in known:
                return None
            problem = progress_problem(self._spark, source, feed.state)
            return problem and f"{feed.target}: the next load of {feed.feed_id} may fail: {problem}"

        found = _all(_each(list(point.feeds), look))
        return tuple(sorted(warning for warning in found if warning))

    def _point(self, restore_point_id: str) -> RestorePoint:
        found = self._store.points(restore_point_id)
        if not found:
            raise RestoreError(
                RestoreErrors.RESTORE_POINT_NOT_FOUND,
                restore_point_id=restore_point_id,
                system_name=self._context.default.system_name,
                environment=self._context.default.environment,
            )
        return found[0]

    def _configured_targets(self) -> dict[str, LoadManifest] | None:
        """Target -> feed of the project now; None when the feed files cannot be read."""

        try:
            return {
                self._qualified(manifest.target_address).lower(): manifest
                for manifest in LoadManager(self._context).build_manifests()
            }
        except Exception as error:  # noqa: BLE001 - reported by _not_of_this_project
            self._logger.warning("The configured feeds could not be read: %s", error)
            return None

    @staticmethod
    def _checked(
        point: RestorePoint, tables: Sequence[RestoredTable], warnings: tuple[str, ...]
    ) -> RestoreCheck:
        problems = _problems(tables)
        return RestoreCheck(
            restore_point_id=point.restore_point_id,
            restorable=not problems,
            problems=problems,
            already_restored=all(t.status in ("UNCHANGED", "SKIPPED") for t in tables),
            warnings=warnings,
        )

    def _look(
        self, feeds: Iterable[RestorePointFeed], configured: dict[str, LoadManifest] | None
    ) -> list[RestoredTable]:
        """Each table with its state now, and PENDING, UNCHANGED, SKIPPED or FAILED."""

        def look(feed: RestorePointFeed) -> RestoredTable:
            table = RestoredTable(feed.feed_id, feed.target, "PENDING", state=feed.state)
            try:
                kind = observe_table(self._spark, feed.target).kind
                if kind is TableKind.MISSING:
                    if configured is not None and feed.target.lower() not in configured:
                        return replace(table, status="SKIPPED")
                    return replace(table, status="FAILED", error="the table does not exist")
                if kind is not TableKind.DELTA:
                    return replace(table, status="FAILED", error=f"it is no Delta table ({kind})")
                try:
                    check_lease_supported(self._spark, feed.target)
                except DataFlowError as error:
                    reason = error.context.get("reason")
                    return replace(
                        table, status="FAILED", error=f"a restore needs a lease on it: {reason}"
                    )
                table = replace(table, previous=read_state(self._spark, feed.target))
                problem = restore_problem(self._spark, feed.target, feed.state)
                if problem is not None:
                    return replace(table, status="FAILED", error=problem)
                if is_in_state(self._spark, feed.target, feed.state):
                    return replace(table, status="UNCHANGED")
                return table
            except Exception as error:  # noqa: BLE001 - every problem is reported together
                return replace(table, status="FAILED", error=_text(error))

        return _all(_each(list(feeds), look))

    # -------------------------------------------------------------- restoring

    def restore(self, restore_point_id: str, initiated_by: str | None = None) -> RestoreResult:
        """Put every table of the restore point back to its recorded state."""

        point = self._point(restore_point_id)
        execution = _Execution(self, restore_point_id, initiated_by)
        configured = self._configured_targets()
        known = {feed.target.lower() for feed in point.feeds}
        not_covered = tuple(
            sorted(
                manifest.feed_meta.unique_identifier
                for target, manifest in (configured or {}).items()
                if target not in known
            )
        )
        if not_covered:
            self._logger.warning(
                "Restore point %s does not cover the feed(s) %s; their targets are left alone.",
                restore_point_id,
                ", ".join(not_covered),
            )
        # An unfinished restore of another point may have changed tables this one lacks.
        pending = self._store.state()
        extra = pending.tables if pending is not None and pending.unfinished else ()
        with execution.leases([*(f.target for f in point.feeds), *(t.target for t in extra)]):
            state = self._store.state()
            unfinished = state is not None and state.unfinished
            held = state is not None and state.runs_held
            execution.held_before = state.held_before if state is not None and unfinished else held
            tables = self._look(point.feeds, configured)
            if unfinished and state is not None:
                tables = _with_first_state(tables, state)
                left_out = [
                    t.target
                    for t in state.tables
                    if t.target.lower() not in known and t.status != "SKIPPED"
                ]
                if left_out:
                    problem = (
                        "an unfinished restore changed this table, which the restore point does "
                        "not cover; call undo_restore() first"
                    )
                    tables += [RestoredTable("", t, "FAILED", error=problem) for t in left_out]
            tables += _not_of_this_project(point, configured)
            tables += self._appended_again(point, tables, configured)
            problems = _problems(tables)
            if problems:
                execution.record(REFUSED, held, tables, "; ".join(problems))
                raise RestoreError(
                    RestoreErrors.NOT_RESTORABLE,
                    restore_point_id=restore_point_id,
                    execution_id=execution.id,
                    problems=list(problems),
                )
            if not unfinished and all(t.status != "PENDING" for t in tables):
                execution.record(NO_OP, held, tables)
                self._logger.info(
                    "Restore point %s: every table is in that state already; no restore is needed.",
                    restore_point_id,
                )
                return execution.result(NO_OP, held, tables, not_covered)
            warnings = self._warnings(point, tables, configured)
            for warning in warnings:
                self._logger.warning("Restore point %s: %s", restore_point_id, warning)
            execution.record(STARTED, True, tables)
            done = execution.apply(tables, lambda table: table.state)
            if any(table.status == "FAILED" for table in done):
                raise self._roll_back(execution, done)
            execution.record(COMPLETED, True, done)
            self._logger.warning(
                "Restore point %s is restored (%s). Runs load nothing until "
                "release_restore_hold() is called.",
                restore_point_id,
                execution.id,
            )
            return execution.result(COMPLETED, True, done, not_covered, warnings)

    def _roll_back(self, execution: _Execution, done: list[RestoredTable]) -> RestoreError:
        """Put every table back to its state before the restore; the error to raise."""

        errors = [f"{t.target}: {t.error}" for t in done if t.status == "FAILED"]
        self._logger.error(
            "The restore %s failed and is rolled back: %s", execution.id, "; ".join(errors)
        )
        reopened = [
            t if t.previous is None else replace(t, status="PENDING", error=None) for t in done
        ]
        back = execution.apply(reopened, lambda table: table.previous)
        left = [f"{t.target}: {t.error}" for t in back if t.status == "FAILED"]
        context: dict[str, Any] = {
            "restore_point_id": execution.restore_point_id,
            "execution_id": execution.id,
            "problems": errors,
        }
        message = "; ".join(errors)
        if left:
            execution.try_record(INCOMPLETE, back, f"{message}; not rolled back: {left}")
            return RestoreError(RestoreErrors.RESTORE_INCOMPLETE, **context, not_rolled_back=left)
        execution.record(ROLLED_BACK, execution.held_before, back, message)
        return RestoreError(RestoreErrors.RESTORE_ROLLED_BACK, **context)

    def undo(self, initiated_by: str | None = None) -> RestoreResult:
        """Put every table of the last restore back to its state before it.

        For a restore that did not finish, and for one that finished while runs are on hold.
        """

        newest = self._newest()  # first, so that an event between the two reads is noticed
        state = self._undoable()
        execution = _Execution(self, state.restore_point_id, initiated_by)
        with execution.leases([table.target for table in state.tables]):
            self._check_newest(newest)
            execution.held_before = state.held_before
            wanted = [
                RestorePointFeed(table.feed_id, "", table.target, table.previous)
                for table in state.tables
                if table.previous is not None
            ]
            tables = [
                replace(table, state=before.state, previous=before.previous)
                for table, before in zip(
                    self._look(wanted, None),
                    [table for table in state.tables if table.previous is not None],
                    strict=True,
                )
            ]
            problems = _problems(tables)
            if problems:
                execution.record(REFUSED, state.runs_held, tables, "; ".join(problems))
                raise RestoreError(
                    RestoreErrors.NOT_RESTORABLE,
                    execution_id=execution.id,
                    undo=True,
                    problems=list(problems),
                )
            execution.record(UNDO_STARTED, True, tables)
            done = execution.apply(tables, lambda table: table.previous)
            left = [f"{t.target}: {t.error}" for t in done if t.status == "FAILED"]
            if left:
                execution.try_record(INCOMPLETE, done, "; ".join(left))
                raise RestoreError(
                    RestoreErrors.RESTORE_INCOMPLETE, execution_id=execution.id, problems=left
                )
            execution.record(UNDONE, execution.held_before, done)
            self._logger.warning(
                "The restore of %s is undone (%s).", state.restore_point_id, execution.id
            )
            return execution.result(UNDONE, execution.held_before, done)

    def _undoable(self) -> RestoreEvent:
        events = self._store.events()
        state = restore_in_force(events)
        if state is None:
            raise RestoreError(
                RestoreErrors.NOTHING_TO_UNDO,
                system_name=self._context.default.system_name,
                last_event=events[-1].event if events else None,
            )
        return state

    def _newest(self) -> int:
        state = self._store.state()
        return state.sequence if state is not None else 0

    def _check_newest(self, before: int) -> None:
        """Refuse when a restore or a release came first while this call waited for leases.

        It would undo or release something else than the caller looked at.
        """

        if self._newest() != before:
            raise RestoreError(
                RestoreErrors.CHANGED_MEANWHILE,
                system_name=self._context.default.system_name,
            )

    def release_hold(self, released_by: str | None = None, force: bool = False) -> bool:
        """Let runs load again; False when they were not on hold."""

        newest = self._newest()
        state = restore_in_force(self._store.events())
        if state is None:
            return False
        execution = _Execution(self, None, released_by)
        with execution.leases([]):
            self._check_newest(newest)
            if state.unfinished and not force:
                raise RestoreError(
                    RestoreErrors.RESTORE_UNFINISHED,
                    execution_id=state.execution_id,
                    restore_point_id=state.restore_point_id,
                )
            execution.id = state.execution_id
            execution.restore_point_id = state.restore_point_id
            execution.held_before = True
            execution.record(
                HOLD_RELEASED,
                False,
                message="forced: the restore had not finished" if state.unfinished else None,
            )
            self._logger.info("The hold on runs is released by %s.", execution.initiated_by)
            return True


class _Execution:
    """One call that changes something: its id, its leases and its events."""

    def __init__(
        self, manager: RestoreManager, restore_point_id: str | None, initiated_by: str | None
    ) -> None:
        self.id = f"HFRX-{uuid.uuid4()}"
        self.restore_point_id = restore_point_id
        self.initiated_by = initiated_by or _user()
        self.held_before = False
        self._manager = manager
        self._context = manager._context
        self._store = manager._store
        self._leases: RunLeases | None = None

    def leases(self, targets: Sequence[str]) -> RunLeases:
        """The leases on the restore history and ``targets``; ``with`` takes them.

        Also with ``[LOAD_LEASE] enabled = false``: a restore must not overlap another one.
        A target that can have none (a view, for example) is left out; the restore then refuses it.
        """

        def can_hold_one(target: str) -> bool:
            try:
                check_lease_supported(self._context.spark_config.spark, target)
            except Exception:  # noqa: BLE001 - the check of the table reports it
                return False
            return True

        self._store.create_history()
        self._leases = RunLeases(
            spark=self._context.spark_config.spark,
            targets=[
                self._store.history_table,
                *(target for target in dict.fromkeys(targets) if can_hold_one(target)),
            ],
            settings=self._context.load_lease,
            run_id=self.id,
            system_name=self._context.default.system_name,
            logger=self._context.logging.logger,
        )
        return self._leases

    def _held(self) -> RunLeases:
        if self._leases is None:
            raise RuntimeError("a restore changes nothing without its leases")
        return self._leases

    def record(
        self,
        event: str,
        runs_held: bool,
        tables: Sequence[RestoredTable] = (),
        message: str | None = None,
    ) -> None:
        self._store.add_event(
            self._held().get(self._store.history_table),
            RestoreEvent(
                sequence=0,
                event_time=datetime.now(UTC),
                event=event,
                execution_id=self.id,
                restore_point_id=self.restore_point_id,
                runs_held=runs_held,
                held_before=self.held_before,
                initiated_by=self.initiated_by,
                message=message,
                tables=tuple(tables),
            ),
            __version__,
        )

    def try_record(self, event: str, tables: Sequence[RestoredTable], message: str) -> None:
        """Record a failure that is raised in any case. Without it, STARTED holds the runs."""

        try:
            self.record(event, True, tables, message)
        except Exception as error:  # noqa: BLE001 - must not replace the error of the restore
            self._context.logging.logger.error("%s could not be recorded: %s", event, error)

    def apply(
        self,
        tables: Sequence[RestoredTable],
        wanted: Callable[[RestoredTable], TableState | None],
    ) -> list[RestoredTable]:
        """Bring each PENDING table into its wanted state, several at once; report each."""

        spark = self._context.spark_config.spark
        leases = self._held()

        def bring(table: RestoredTable) -> RestoredTable:
            state = wanted(table)
            if table.status != "PENDING" or state is None:
                return table
            try:
                if is_in_state(spark, table.target, state):
                    return replace(table, status="UNCHANGED")
                restore_table(leases.get(table.target), table.target, state, self.id)
                self._context.logging.logger.info(
                    "%s is back in the state of version %d.", table.target, state.version
                )
                return replace(table, status="RESTORED")
            except Exception as error:  # noqa: BLE001 - reported with the others
                return replace(table, status="FAILED", error=_text(error))

        return _all(_each(tables, bring))

    def result(
        self,
        status: str,
        runs_held: bool,
        tables: Sequence[RestoredTable],
        not_covered: tuple[str, ...] = (),
        warnings: tuple[str, ...] = (),
    ) -> RestoreResult:
        return RestoreResult(
            execution_id=self.id,
            restore_point_id=self.restore_point_id,
            status=status,
            runs_held=runs_held,
            tables=tuple(tables),
            feeds_not_covered=not_covered,
            warnings=warnings,
        )


def restore_in_force(events: Iterable[RestoreEvent]) -> RestoreEvent | None:
    """The restore an undo takes back: the last one that is neither undone nor rolled back.

    A second restore on top of the first, while runs are on hold, is taken back first. An
    attempt to finish an unfinished restore takes its place.
    """

    open_restores: list[RestoreEvent] = []
    for event in events:
        if event.event in RECORD_ONLY:
            continue
        if event.event == HOLD_RELEASED:
            open_restores.clear()
        elif event.event in (ROLLED_BACK, UNDONE):
            del open_restores[-1:]
        else:
            starts = event.event == STARTED
            if open_restores and (not starts or open_restores[-1].unfinished):
                open_restores.pop()
            open_restores.append(event)
    return open_restores[-1] if open_restores else None


def _not_of_this_project(
    point: RestorePoint, configured: dict[str, LoadManifest] | None
) -> list[RestoredTable]:
    """A problem when no feed of the project writes any target of the restore point, or when
    the feeds cannot be told: one of them may keep rows that go back."""

    if configured is None:
        problem = (
            "the feed files of the project cannot be read (the log says why), so it cannot be "
            "told whether a feed would load the same rows twice afterwards. Correct them, or take "
            "the broken file out of the project"
        )
        first = point.feeds[0]
        return [RestoredTable(first.feed_id, first.target, "FAILED", error=problem)]
    if any(feed.target.lower() in configured for feed in point.feeds):
        return []
    first = point.feeds[0]
    problem = "no feed of this project writes any target of the restore point"
    return [RestoredTable(first.feed_id, first.target, "FAILED", error=problem)]


def _with_first_state(tables: Sequence[RestoredTable], state: RestoreEvent) -> list[RestoredTable]:
    """The tables with the state before the unfinished restore, which an undo goes back to."""

    first = {table.target.lower(): table.previous for table in state.tables}
    return [
        replace(table, previous=first.get(table.target.lower()) or table.previous)
        for table in tables
    ]


def _problems(tables: Iterable[RestoredTable]) -> tuple[str, ...]:
    return tuple(
        f"{t.feed_id + ': ' if t.feed_id else ''}{t.target}: {t.error}"
        for t in tables
        if t.status == "FAILED"
    )


def _each[T, R](items: Sequence[T], work: Callable[[T], R]) -> list[R | Exception]:
    """``work`` for each item, several at once; an exception stands in its item's place."""

    interrupted = threading.Event()

    def attempt(item: T) -> R | Exception:
        if interrupted.is_set():
            raise InterruptedError("not started: the call was interrupted")
        try:
            return work(item)
        except Exception as error:  # noqa: BLE001 - raised or reported by the caller
            return error
        except BaseException:
            interrupted.set()
            raise

    pool = ThreadPoolExecutor(max_workers=_PARALLEL, thread_name_prefix="handuflow-restore")
    try:
        return list(pool.map(attempt, items))
    except BaseException:
        # After an interrupt, tables whose turn has not come are left alone.
        interrupted.set()
        raise
    finally:
        pool.shutdown(wait=True, cancel_futures=True)


def _all[R](results: Iterable[R | Exception]) -> list[R]:
    done: list[R] = []
    for result in results:
        if isinstance(result, Exception):
            raise result
        done.append(result)
    return done


def _text(error: BaseException) -> str:
    return str(error) if isinstance(error, HanduflowError) else reason_of(error)


def _user() -> str:
    try:
        name = getpass.getuser()
    except (OSError, KeyError, ImportError):
        name = "unknown"
    return f"{name}@{socket.gethostname()}"
