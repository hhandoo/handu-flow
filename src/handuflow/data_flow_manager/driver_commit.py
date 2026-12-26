"""A lease renewal that needs no Spark task.

Every SQL statement that commits to a Delta table also runs Spark jobs. While a stage
fills every task slot of the cluster those jobs wait, for as long as the stage lasts, and a
healthy run could not show that it is alive. ``renew_on_driver`` makes the same change-free
commit through Delta's own transaction class, on the driver alone. It is the class every
Delta command commits with, so conflict detection and the transaction id work the same.

That class is not a public API of Delta. Where it is missing or looks different (another
Delta version, a platform with its own Delta) ``DriverCommitUnavailable`` is raised before
or instead of a commit, and the caller renews with SQL.
"""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

# With the list of all data files in a commit's checksum file, Delta checks that list after
# the commit with a Spark job whenever the time zone is not UTC. Without the list (as for
# every larger table) there is nothing to check. Set in the renewal's own session only.
FILES_IN_CHECKSUM_CONF = "spark.databricks.delta.allFilesInCrc.enabled"
_WRITE = "org.apache.spark.sql.delta.DeltaOperations$Write"


class DriverCommitUnavailable(Exception):
    """Delta's transaction class cannot be used here; nothing is known to be committed."""


class DriverCommitHangs(Exception):
    """The renewal did not finish in time and is not known to be committed."""


@dataclass(frozen=True, slots=True)
class DriverRenewal:
    """The renewal's commit (None: Delta holds this token or a newer one already) and the
    newest lease token the table holds after it (None: no lease)."""

    version: int | None
    lease_token: int | None


def renew_on_driver(
    session: SparkSession,
    table_identifier: str,
    *,
    heartbeat_app_id: str,
    lease_app_id: str,
    token: int,
    user_metadata: str,
    timeout: float,
) -> DriverRenewal:
    """Commit ``heartbeat_app_id``/``token`` with ``user_metadata`` and no action on any file.

    ``session`` is used for this call only. The work runs in a thread of its own, for two
    reasons. The session becomes the active one of that thread and never the caller's. And
    Delta can still need a Spark job (the state of a table whose log has no checksum files):
    when the thread is not back after ``timeout`` seconds, the table itself is asked whether
    the commit landed.
    """

    committed = _Task(
        lambda: _commit(session, table_identifier, heartbeat_app_id, token, user_metadata)
    )
    if committed.wait(timeout):
        version = committed.result()
        if version is None:
            return DriverRenewal(None, None)
        tokens = _Task(lambda: _tokens(session, table_identifier, lease_app_id, heartbeat_app_id))
        if not tokens.wait(timeout):
            raise DriverCommitHangs(f"no answer from {table_identifier} in {timeout:.0f} s")
        return DriverRenewal(version, tokens.result()[lease_app_id])
    tokens = _Task(lambda: _tokens(session, table_identifier, lease_app_id, heartbeat_app_id))
    if tokens.wait(timeout):
        found = tokens.result()
        if found[heartbeat_app_id] == token:
            return DriverRenewal(int(found["version"] or 0), found[lease_app_id])
    raise DriverCommitHangs(f"no commit to {table_identifier} in {timeout:.0f} s")


class _Task:
    """``work`` in a daemon thread: a hanging one neither blocks its caller nor the exit."""

    def __init__(self, work: Callable[[], Any]) -> None:
        self._done = threading.Event()
        self._value: Any = None
        self._error: BaseException | None = None
        threading.Thread(
            target=self._run, args=(work,), name="handuflow-renew", daemon=True
        ).start()

    def _run(self, work: Callable[[], Any]) -> None:
        try:
            self._value = work()
        except BaseException as error:  # noqa: BLE001 - raised again by result()
            self._error = error
        finally:
            self._done.set()

    def wait(self, timeout: float) -> bool:
        return self._done.wait(timeout)

    def result(self) -> Any:
        if self._error is not None:
            raise self._error
        return self._value


class _Active:
    """Make ``session`` the JVM thread's active session, then put the earlier one back."""

    def __init__(self, session: SparkSession) -> None:
        self._java: Any = session._jsparkSession  # pyright: ignore[reportPrivateUsage]
        self._sessions: Any = session._jvm.org.apache.spark.sql.SparkSession  # type: ignore[union-attr]  # pyright: ignore[reportPrivateUsage]
        self._earlier: Any = None

    def __enter__(self) -> None:
        self._earlier = self._sessions.getActiveSession()
        self._sessions.setActiveSession(self._java)

    def __exit__(self, *_: object) -> None:
        if self._earlier is not None and self._earlier.isDefined():
            self._sessions.setActiveSession(self._earlier.get())
        else:
            self._sessions.clearActiveSession()


def _commit(
    session: SparkSession, table_identifier: str, app_id: str, token: int, user_metadata: str
) -> int | None:
    try:
        with _Active(session):
            jvm: Any = session._jvm  # pyright: ignore[reportPrivateUsage]
            nothing = jvm.scala.Option.apply(None)
            transaction = _delta_table(session, table_identifier).startTransaction(nothing)
            # Reading the id also makes a concurrent commit with the same id a conflict.
            if int(transaction.txnVersion(app_id)) >= token:
                return None
            actions = jvm.java.util.ArrayList()
            now = jvm.scala.Option.apply(int(time.time() * 1000))
            actions.add(jvm.org.apache.spark.sql.delta.actions.SetTransaction(app_id, token, now))
            sequence = jvm.scala.jdk.javaapi.CollectionConverters.asScala(actions).toSeq()
            operation = _append_operation(session, user_metadata)
            _leave_checkpoint_to_others(transaction)
    except Exception as error:
        raise DriverCommitUnavailable(f"{type(error).__name__}: {error}") from error
    with _Active(session):
        return int(transaction.commit(sequence, operation))


def _leave_checkpoint_to_others(transaction: Any) -> None:
    """Take the checkpoint out of what Delta does after this commit.

    Delta writes one after every tenth commit or so (delta.checkpointInterval), with Spark
    jobs. Behind a stage that fills every task slot it would keep the table's snapshot
    locked, and with it every further renewal. A later commit writes the checkpoint; until
    then a reader of the table reads some more small log files.
    """

    hooks = transaction.postCommitHooks()
    for index in reversed(range(hooks.length())):
        if "CheckpointHook" in str(hooks.apply(index).getClass().getName()):
            hooks.remove(index)


def _append_operation(session: SparkSession, user_metadata: str) -> Any:
    """Delta's description of an append, the one operation that carries a userMetadata."""

    jvm: Any = session._jvm  # pyright: ignore[reportPrivateUsage]
    gateway: Any = session.sparkContext._gateway  # pyright: ignore[reportPrivateUsage]
    loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    write = jvm.java.lang.Class.forName(_WRITE, True, loader)
    (constructor,) = write.getConstructors()
    # The fields of a case class are declared in the order of its parameters.
    names = [item.getName() for item in write.getDeclaredFields()][
        : constructor.getParameterCount()
    ]
    values = gateway.new_array(jvm.java.lang.Object, len(names))
    for index, name in enumerate(names):
        values[index] = jvm.scala.Option.apply(user_metadata if name == "userMetadata" else None)
    values[names.index("mode")] = jvm.org.apache.spark.sql.SaveMode.Append
    operation = constructor.newInstance(values)
    if operation.userMetadata().get() != user_metadata:
        raise ValueError("the operation does not carry the renewal's record")
    return operation


def _tokens(session: SparkSession, table_identifier: str, *app_ids: str) -> dict[str, int | None]:
    """The table's newest version and the transaction version it holds for each id."""

    try:
        with _Active(session):
            snapshot = _delta_table(session, table_identifier).update()
            known = snapshot.transactions()
            found: dict[str, int | None] = {
                name: int(known.apply(name)) if known.contains(name) else None for name in app_ids
            }
            found["version"] = int(snapshot.version())
            return found
    except Exception as error:
        raise DriverCommitUnavailable(f"{type(error).__name__}: {error}") from error


def schema_in_log(session: SparkSession, table_identifier: str, version: int) -> StructType:
    """The table's schema at ``version`` as the Delta log records it, whatever its age.

    Delta refuses time travel past delta.deletedFileRetentionDuration because data files may
    be gone. The schema is in the log, so that does not concern it. Raises
    DriverCommitUnavailable when the log no longer has it or Delta's classes differ.
    """

    try:
        nothing = session._jvm.scala.Option.apply(None)  # type: ignore[union-attr]  # pyright: ignore
        log = _delta_table(session, table_identifier).deltaLog()
        snapshot = log.getSnapshotAt(version, nothing, nothing, False)
        if int(snapshot.version()) != version:
            raise ValueError(f"the log gave version {snapshot.version()}, not {version}")
        return StructType.fromJson(json.loads(snapshot.schema().json()))
    except Exception as error:
        raise DriverCommitUnavailable(f"{type(error).__name__}: {error}") from error


def partitioning_in_log(session: SparkSession, table_identifier: str, version: int) -> list[str]:
    """The table's partition columns at ``version``, read and refused like ``schema_in_log``."""

    try:
        nothing = session._jvm.scala.Option.apply(None)  # type: ignore[union-attr]  # pyright: ignore
        log = _delta_table(session, table_identifier).deltaLog()
        snapshot = log.getSnapshotAt(version, nothing, nothing, False)
        if int(snapshot.version()) != version:
            raise ValueError(f"the log gave version {snapshot.version()}, not {version}")
        names = snapshot.metadata().partitionColumns()
        return [str(names.apply(index)) for index in range(names.length())]
    except Exception as error:
        raise DriverCommitUnavailable(f"{type(error).__name__}: {error}") from error


def table_id_in_log(session: SparkSession, table_identifier: str, version: int) -> str:
    """The table's Delta id at ``version``, read and refused like ``schema_in_log``."""

    try:
        nothing = session._jvm.scala.Option.apply(None)  # type: ignore[union-attr]  # pyright: ignore
        log = _delta_table(session, table_identifier).deltaLog()
        snapshot = log.getSnapshotAt(version, nothing, nothing, False)
        if int(snapshot.version()) != version:
            raise ValueError(f"the log gave version {snapshot.version()}, not {version}")
        return str(snapshot.metadata().id())
    except Exception as error:
        raise DriverCommitUnavailable(f"{type(error).__name__}: {error}") from error


def _delta_table(session: SparkSession, table_identifier: str) -> Any:
    """Delta's own handle on the table, as its commands resolve it (any catalog)."""

    return DeltaTable.forName(session, table_identifier)._jdt.table()  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType]
