"""The run's target lease (C30) and run snapshot (C18) as one load strategy uses them.

A strategy reads ``configuration_context.run_leases`` and
``configuration_context.run_snapshot`` through ``getattr`` (tests pass a
SimpleNamespace stand-in). When either is None (the lease is disabled, or a test
runs a strategy directly) the strategy behaves exactly as without them.

``TargetFence`` wraps the run's lease on the strategy's target:

* ``commit`` runs one fenced data commit (append, MERGE, overwrite) with the
  lease token and the epoch mirror, confirms it and maps a commit that failed or
  that Delta skipped because the lease moved to HF-LOAD-024 TARGET_LEASE_LOST.
* ``create`` runs the first create of a missing target; the creating commit is
  the acquire. A create that lost to another creator raises ``CreateRaced``.
* ``anchor`` writes a change-free fenced commit before a progress ALTER when the
  load made no data commit of its own (design 3.7, progress anchor).
* ``check_unfenced`` is the lease check before a commit Delta cannot fence
  (ALTER TBLPROPERTIES, OPTIMIZE, VACUUM).

Fenced commits on one target are serialized within the run (one lock per lease):
tokens are issued in ``fenced_write`` order, so a commit that took a lower token
must land before one that took a higher token, or Delta would skip it.
"""

from __future__ import annotations

import threading
import time
import weakref
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

from pyspark.sql import SparkSession

from ...dataclasses.run_snapshot import PinnedTable
from ..lease import (
    LEASE_APP_ID,
    FencedWrite,
    TargetLease,
    commit_empty,
    find_tagged_commit,
    is_create_race,
)
from ..run_snapshot import source_replaced_error

_LOCKS: weakref.WeakKeyDictionary[TargetLease, threading.Lock] = weakref.WeakKeyDictionary()
_LOCKS_GUARD = threading.Lock()


def _commit_lock(lease: TargetLease) -> threading.Lock:
    with _LOCKS_GUARD:
        lock = _LOCKS.get(lease)
        if lock is None:
            lock = threading.Lock()
            _LOCKS[lease] = lock
        return lock


class CreateRaced(Exception):
    """Another run created the target first; the load is planned again."""


@contextmanager
def creating(target_identifier: str) -> Iterator[None]:
    """Report a create that failed because the table exists by now as ``CreateRaced``."""

    try:
        yield
    except Exception as error:
        if is_create_race(error):
            raise CreateRaced(f"another run created {target_identifier}") from error
        raise


class TargetFence:
    """The run's lease on one strategy's target, or nothing when the lease is off."""

    def __init__(self, configuration_context: Any, target_identifier: str) -> None:
        self._context = configuration_context
        self.target_identifier = target_identifier
        self._lease: TargetLease | None = None
        self._resolved = False
        #: Fenced commits of this load (data, create and anchor commits).
        self.commits = 0
        #: Whether this load committed data to the target (reported in HF-LOAD-024).
        self.data_committed = False
        #: Whether the current attempt made a fenced commit (the progress anchor).
        self.committed_this_attempt = False

    @property
    def lease(self) -> TargetLease | None:
        """The run's lease on the target; None when the run holds no leases."""

        if not self._resolved:
            run_leases = getattr(self._context, "run_leases", None)
            if run_leases is not None:
                try:
                    self._lease = run_leases.get(self.target_identifier)
                except KeyError as error:
                    raise RuntimeError(
                        f"the run holds leases but none on the target {self.target_identifier}"
                    ) from error
            self._resolved = True
        return self._lease

    @property
    def spark(self) -> SparkSession:
        lease = self.lease
        if lease is None:
            raise RuntimeError("fenced write used without a target lease")
        return lease.spark

    def start_attempt(self) -> None:
        self.committed_this_attempt = False

    def ensure_held(self) -> None:
        """Take the lease of a target that was missing when the run acquired its leases.

        Another run created the target meanwhile (or this load's create lost the
        race): the normal acquire applies, waiting or raising HF-LOAD-023. A target
        that is still missing stays deferred for ``create``.
        """

        lease = self.lease
        if lease is None or lease.epoch is not None:
            return
        run_leases = getattr(self._context, "run_leases", None)
        wait = getattr(run_leases, "wait_seconds", None)
        if wait is None:
            wait = lease.settings.wait_seconds
        lease.acquire(deadline=time.monotonic() + wait)

    @property
    def deferred(self) -> bool:
        lease = self.lease
        return lease is not None and lease.epoch is None and lease.deferred

    def commit(
        self,
        step: str,
        action: Callable[[FencedWrite], Any],
        *,
        may_be_empty: bool = False,
        data: bool = True,
        rewrite: bool = False,
    ) -> int | None:
        """Run one fenced commit; its version, or None for a MERGE that changed nothing.

        ``action`` writes with ``write.options`` or in ``write.session()``. Delta
        records no commit for a MERGE that changed nothing (``may_be_empty``):
        then a missing commit is only an error when the lease moved, which the
        history read of ``check_unfenced_step`` tells. ``data`` is False for a
        commit that carries no rows (the progress anchor). ``rewrite`` marks a commit
        that rewrites the same rows (a new partitioning).
        """

        lease = self.lease
        if lease is None:
            raise RuntimeError("fenced write used without a target lease")
        with _commit_lock(lease):
            write = lease.fenced_write(step, data_committed=self.data_committed, rewrite=rewrite)
            try:
                action(write)
            except Exception as error:
                lease.commit_failed(write, error)
                raise  # commit_failed always raises; this keeps type checkers informed
            if may_be_empty:
                version = find_tagged_commit(
                    lease.spark, self.target_identifier, write.before, write.user_metadata
                )
                if version is None:
                    lease.check_unfenced_step(step, data_committed=self.data_committed)
                    return None
            else:
                version = lease.confirm(write)
        self._committed(data)
        return version

    @contextmanager
    def merging(self, step: str, spark: SparkSession) -> Iterator[SparkSession]:
        """The session a MERGE on the target runs in; fenced under the run's lease.

        Without a lease this is ``spark`` and nothing else happens. Under the lease
        it is a fresh child session whose confs carry the token and the epoch
        mirror (one per commit), and the commit is confirmed after the block. A
        MERGE that changed nothing records no commit; that is only an error when
        the lease moved.
        """

        if self.lease is None:
            yield spark
            return
        lease = self.lease
        with _commit_lock(lease):
            write = lease.fenced_write(step, data_committed=self.data_committed)
            try:
                # The MERGE runs inside the block, between fenced_write and the check.
                yield write.session()
            except Exception as error:
                lease.commit_failed(write, error)
                raise
            version = find_tagged_commit(
                lease.spark, self.target_identifier, write.before, write.user_metadata
            )
            if version is None:
                lease.check_unfenced_step(step, data_committed=self.data_committed)
                return
        self._committed(True)

    def create(self, step: str, action: Callable[[FencedWrite], Any]) -> int:
        """The first create of the missing target; the creating commit is the acquire."""

        lease = self.lease
        if lease is None:
            raise RuntimeError("fenced write used without a target lease")
        with _commit_lock(lease):
            write = lease.fenced_create(step)
            with creating(self.target_identifier):
                action(write)
            version = lease.confirm(write)
        self._committed(True)
        return version

    def anchor(self, step: str) -> None:
        """A change-free fenced commit, unless this attempt already made a fenced commit."""

        if self.lease is None or self.committed_this_attempt:
            return

        def empty(write: FencedWrite) -> None:
            commit_empty(
                self.spark,
                self.target_identifier,
                app_id=LEASE_APP_ID,
                token=write.token,
                user_metadata=write.user_metadata,
            )

        self.commit(step, empty, data=False)

    def check_unfenced(self, step: str) -> None:
        """HF-LOAD-024 before an ALTER, OPTIMIZE or VACUUM when the lease may be gone."""

        lease = self.lease
        if lease is not None:
            lease.check_unfenced_step(step, data_committed=self.data_committed)

    def _committed(self, data: bool) -> None:
        self.commits += 1
        self.committed_this_attempt = True
        if data:
            self.data_committed = True

    def result_fields(self) -> dict[str, Any]:
        """The LoadResult lease fields (their defaults when the run holds no lease)."""

        lease = self.lease
        if lease is None:
            return {}
        return {
            "lease_epoch": lease.epoch,
            "lease_waited_seconds": lease.waited_seconds,
            "lease_taken_over_from": lease.taken_over_from,
            "lease_commits": self.commits,
        }


def snapshot_pin(configuration_context: Any, feed_id: str) -> PinnedTable | None:
    """The pinned source version of the feed's load in the run snapshot, or None.

    None when there is no run snapshot, the feed is not in it, its source is
    chained (the load pins its own version) or the source could not be pinned.
    """

    snapshot = getattr(configuration_context, "run_snapshot", None)
    if snapshot is None:
        return None
    pin = snapshot.source(feed_id)
    if pin is None or not pin.is_pinned:
        return None
    return pin


def pin_version(pin: PinnedTable) -> int:
    """The version of a pin ``snapshot_pin`` returned (always pinned)."""

    if pin.version is None:
        raise ValueError(f"{pin.display_name} has no pinned version")
    return pin.version


def check_pin_table_id(feed_id: str, pin: PinnedTable, seen_table_id: str | None) -> None:
    """HF-LOAD-026 when the source's table id is no longer the pinned one.

    A source that is gone (``seen_table_id`` None) is left to the read, which
    raises the usual SOURCE_NOT_FOUND.
    """

    if seen_table_id is not None and seen_table_id != pin.table_id:
        raise source_replaced_error(feed_id, pin, seen_table_id)
