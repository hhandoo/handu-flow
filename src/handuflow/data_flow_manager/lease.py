"""Epoch-fenced lease on a target table, stored in the target's own Delta log (C30).

One run at a time may write a target. The lease lives in the target's Delta log;
there is no lease table:

* **Authority.** Delta's idempotent-transaction id for the appId ``handuflow:lease``.
  Its version is the *lease token* ``epoch << 20 | seq``. A commit whose token is not
  above the table's current version for that appId is skipped by Delta, and a commit
  whose read snapshot predates a winning commit that set the same appId fails with
  ``ConcurrentTransactionException``. So once a run has committed epoch ``e + 1``, no
  commit of epoch ``e`` that carries the token can land any more, whatever clocks or
  pauses say.
* **Records.** Acquire, renew, release and break are change-free commits (no row
  changes; no data file except on append-only targets, see ``commit_empty``) whose
  ``commitInfo.userMetadata`` is
  ``handuflow:lease:{json}``. They describe the holder for operators and for expiry;
  they are never trusted for safety.
* **Epoch mirror.** The userMetadata of every fenced data commit is
  ``handuflow:<run_id>:<uuid>[;step=partitioning];lease=<epoch>``, so a reader finds
  the epoch even when the lease records scrolled out of the history window that was read.
* **Heartbeat.** Renewals use their own appId ``handuflow:lease-hb``: a renewal on the
  lease appId would abort the holder's own in-flight MERGE. A renewal commits on the
  driver alone (``driver_commit``), so a stage that fills the cluster cannot delay it.

The building blocks are ``TargetLease`` (one target), ``FencedWrite`` (the options or
child session that carry the token on a data commit), ``LeaseHeartbeat`` (the renewer
thread), ``RunLeases`` (all targets of a run, sorted, released in reverse) and the
operator helpers ``break_target_lease`` and ``lease_status``. The shared SparkSession's
configuration is never changed: every conf this module sets is set on a fresh child
session from ``spark.newSession()``, which first receives a copy of the caller's
runtime settings so that a fenced write behaves like the same write unfenced.
"""

from __future__ import annotations

import json
import logging
import os
import random
import re
import socket
import threading
import time
import uuid
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from types import TracebackType
from typing import Any, cast

from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ..dataclasses.address import TableIdentity, identifier_identity
from ..platform.configurator.dataclasses.load_lease import LoadLeaseConfiguration
from ..platform.exceptions import DataFlowError, LoadErrors
from .driver_commit import (
    FILES_IN_CHECKSUM_CONF,
    DriverCommitHangs,
    DriverCommitUnavailable,
    renew_on_driver,
)

LEASE_APP_ID = "handuflow:lease"
HEARTBEAT_APP_ID = "handuflow:lease-hb"
RECORD_PREFIX = "handuflow:lease:"
SEQ_BITS = 20
MAX_SEQ = (1 << SEQ_BITS) - 1
# txnVersion is a signed 64-bit long, so an epoch must stay below 2**(63 - SEQ_BITS).
MAX_EPOCH = (1 << (63 - SEQ_BITS)) - 1

TXN_APP_ID_CONF = "spark.databricks.delta.write.txnAppId"
TXN_VERSION_CONF = "spark.databricks.delta.write.txnVersion"
USER_METADATA_CONF = "spark.databricks.delta.commitInfo.userMetadata"
RETENTION_PROPERTY = "delta.setTransactionRetentionDuration"
APPEND_ONLY_PROPERTY = "delta.appendOnly"

OP_ACQUIRE = "acquire"
OP_RENEW = "renew"
OP_RELEASE = "release"
OP_BREAK = "break"
# Not written: a fenced data commit seen through its epoch mirror only.
OP_DATA = "data"

# History depths read in turn when the first window holds no usable record
# (None = the whole log).
_DEEPER_WINDOWS: tuple[int | None, ...] = (200, 800, None)
# The error conditions of Delta's refusals to name an identity column.
_IDENTITY_REFUSAL = "DELTA_IDENTITY_COLUMNS"
_MIRROR = re.compile(r"^handuflow:.*;lease=(\d+)$", re.DOTALL)
REWRITE_MARK = ";step=partitioning"
_REWRITE = re.compile(
    rf"^handuflow:.*:[0-9a-f]{{8}}(?:-[0-9a-f]{{4}}){{3}}-[0-9a-f]{{12}}{REWRITE_MARK}(?:;lease=\d+)?$",
    re.DOTALL,
)
_NOT_FOUND_CONDITIONS = (
    "TABLE_OR_VIEW_NOT_FOUND",
    "SCHEMA_NOT_FOUND",
    "DELTA_TABLE_NOT_FOUND",
    "DELTA_PATH_DOES_NOT_EXIST",
    "PATH_NOT_FOUND",
)
# Delta errors raised when a concurrent commit won.
_CONFLICTS = (
    "ConcurrentAppendException",
    "DELTA_CONCURRENT_APPEND",
    "ConcurrentDeleteReadException",
    "DELTA_CONCURRENT_DELETE_READ",
    "ConcurrentTransactionException",
    "DELTA_CONCURRENT_TRANSACTION",
    "ProtocolChangedException",
    "DELTA_PROTOCOL_CHANGED",
    "MetadataChangedException",
    "DELTA_METADATA_CHANGED",
)
_CONCURRENT_TRANSACTION = ("ConcurrentTransactionException", "DELTA_CONCURRENT_TRANSACTION")
_ALREADY_EXISTS = (
    "TABLE_OR_VIEW_ALREADY_EXISTS",
    "DELTA_TABLE_ALREADY_EXISTS",
    "TableAlreadyExistsException",
    "ProtocolChangedException",
    "DELTA_PROTOCOL_CHANGED",
    "FileAlreadyExistsException",
)
# Attempts of one acquire whose proposal Delta skipped or which returned too late.
_MAX_SKIPPED_PROPOSALS = 5
_MAX_LATE_ACQUIRES = 3
_MAX_BREAK_ATTEMPTS = 5
# Commits read by the first DESCRIBE HISTORY of ``find_tagged_commit`` (then x4).
_TAGGED_FIRST_DEPTH = 16
# Heartbeat failures in a row after which the holder can no longer prove it is live.
MAX_HEARTBEAT_FAILURES = 3
# Renewals (one commit each, on different targets) that run at the same time.
MAX_PARALLEL_RENEWALS = 8
# The least time a renewal on the driver gets before the table is asked about it.
MIN_RENEWAL_TIMEOUT = 10.0
# How often a commit check renews a lease that has too little validity left.
MAX_CHECK_RENEWALS = 2

_LOGGER = logging.getLogger("handuflow.lease")


# ======================================================================== tokens


def lease_token(epoch: int, seq: int = 0) -> int:
    """The txnVersion of commit ``seq`` of lease ``epoch``: ``epoch << 20 | seq``."""

    if not 0 <= seq <= MAX_SEQ:
        raise ValueError(f"lease sequence {seq} is outside 0..{MAX_SEQ}")
    if not 0 <= epoch <= MAX_EPOCH:
        raise ValueError(f"lease epoch {epoch} is outside 0..{MAX_EPOCH}")
    return (epoch << SEQ_BITS) | seq


def token_epoch(token: int) -> int:
    """The epoch of a lease token."""

    return token >> SEQ_BITS


def mirror_user_metadata(run_id: str, epoch: int | None, *, rewrite: bool = False) -> str:
    """The userMetadata of a data commit: ``handuflow:<run_id>:<uuid>;lease=<epoch>``.

    ``rewrite`` marks a commit that rewrote the table without changing a row (a new
    partitioning) with ``;step=partitioning`` before the lease (``is_rewrite_commit``).
    ``epoch`` is None when the run holds no lease.
    """

    step = REWRITE_MARK if rewrite else ""
    lease = "" if epoch is None else f";lease={epoch}"
    return f"handuflow:{run_id}:{uuid.uuid4()}{step}{lease}"


def is_rewrite_commit(user_metadata: str | None) -> bool:
    """Whether handu-flow wrote the commit only to rewrite the same rows (a new partitioning).

    The change feed shows such a commit as a delete and an insert of every row.
    """

    return user_metadata is not None and _REWRITE.match(user_metadata) is not None


# ======================================================================== state


@dataclass(frozen=True, slots=True)
class LeaseRecord:
    """One lease record (or epoch mirror) read from the target's history.

    ``version`` and ``committed_at`` (seconds since the Unix epoch, from the
    commit's timestamp) describe the commit; the other fields come from its
    userMetadata. A mirror has ``op == "data"`` and only knows its epoch.
    """

    op: str
    epoch: int
    version: int
    committed_at: float
    run_id: str | None = None
    system_name: str | None = None
    feeds: tuple[str, ...] = ()
    host: str | None = None
    pid: int | None = None
    application_id: str | None = None
    duration_s: float | None = None
    nonce: str | None = None
    acquired_at: str | None = None
    taken_over_from: str | None = None
    reason: str | None = None

    @property
    def is_mirror(self) -> bool:
        return self.op == OP_DATA


@dataclass(frozen=True, slots=True)
class LeaseState:
    """What the target's history says about its lease.

    ``epoch`` is the highest epoch seen in records and mirrors (0: none).
    ``record`` is the newest record or mirror of that epoch (None when there is
    none). ``whole_log`` tells whether the whole history was read, and
    ``has_lease_history`` whether any record or mirror was seen at all.
    """

    epoch: int
    record: LeaseRecord | None
    whole_log: bool
    has_lease_history: bool
    latest_version: int

    @property
    def is_free(self) -> bool:
        """No record, or the newest one released or broke the lease."""

        return self.record is None or self.record.op in (OP_RELEASE, OP_BREAK)


def _parse_record(version: int, committed_at: float, metadata: str | None) -> LeaseRecord | None:
    if not metadata:
        return None
    if metadata.startswith(RECORD_PREFIX):
        try:
            body = json.loads(metadata[len(RECORD_PREFIX) :])
        except ValueError:
            return None
        if not isinstance(body, dict):
            return None
        data = cast(dict[str, Any], body)
        epoch = data.get("epoch")
        op = data.get("op")
        if not isinstance(epoch, int) or isinstance(epoch, bool) or not isinstance(op, str):
            return None
        duration = data.get("duration_s")
        pid = data.get("pid")
        return LeaseRecord(
            op=op,
            epoch=epoch,
            version=version,
            committed_at=committed_at,
            run_id=_text(data.get("run_id")),
            system_name=_text(data.get("system_name")),
            feeds=tuple(str(feed) for feed in cast(list[Any], data.get("feeds") or [])),
            host=_text(data.get("host")),
            pid=pid if isinstance(pid, int) else None,
            application_id=_text(data.get("application_id")),
            duration_s=float(duration) if isinstance(duration, (int, float)) else None,
            nonce=_text(data.get("nonce")),
            acquired_at=_text(data.get("acquired_at")),
            taken_over_from=_text(data.get("taken_over_from")),
            reason=_text(data.get("reason")),
        )
    match = _MIRROR.match(metadata)
    if match is None:
        return None
    return LeaseRecord(
        op=OP_DATA, epoch=int(match.group(1)), version=version, committed_at=committed_at
    )


def _text(value: object) -> str | None:
    return None if value is None else str(value)


def read_lease_state(spark: SparkSession, table_identifier: str, window: int) -> LeaseState:
    """Read the lease state from ``DESCRIBE HISTORY``, deepening the window on demand.

    The first read covers the newest ``window`` commits. When it holds no record
    of the highest epoch it saw (or no record or mirror at all), the read is
    repeated over 200, 800 and finally all commits, so a lease whose records
    scrolled out of the first window is still found.
    """

    depths: list[int | None] = [window, *(d for d in _DEEPER_WINDOWS if d is None or d > window)]
    state = _read_history(spark, table_identifier, depths[0])
    for depth in depths[1:]:
        if state.record is not None or state.whole_log:
            return state
        state = _read_history(spark, table_identifier, depth)
    return state


def _read_history(spark: SparkSession, table_identifier: str, depth: int | None) -> LeaseState:
    limit = "" if depth is None else f" LIMIT {int(depth)}"
    rows = (
        spark.sql(f"DESCRIBE HISTORY {table_identifier}{limit}")  # pyright: ignore[reportUnknownMemberType]
        .select(
            "version",
            F.col("timestamp").cast("double").alias("committed_at"),
            "userMetadata",
        )
        .collect()
    )
    records: list[LeaseRecord] = []
    latest = -1
    for row in rows:
        version = int(row["version"])
        latest = max(latest, version)
        record = _parse_record(
            version, float(row["committed_at"] or 0.0), cast(str | None, row["userMetadata"])
        )
        if record is not None:
            records.append(record)
    whole = depth is None or len(rows) < depth or (bool(rows) and min_version(rows) == 0)
    if not records:
        return LeaseState(0, None, whole, False, latest)
    epoch = max(record.epoch for record in records)
    newest = max((record for record in records if record.epoch == epoch), key=lambda r: r.version)
    real = [r for r in records if r.epoch == epoch and not r.is_mirror]
    ended = [r for r in real if r.op in (OP_RELEASE, OP_BREAK)]
    if ended:
        # Final for its epoch: the next holder takes a higher one. A renewal the driver gave
        # up waiting for can still land after the release, and holds nothing.
        return LeaseState(epoch, max(ended, key=lambda r: r.version), whole, True, latest)
    if newest.is_mirror and real:
        # A data commit after the record of the same epoch: the record says who
        # holds the lease; the mirror is the holder's newest sign of life.
        holder = max(real, key=lambda r: r.version)
        newest = replace(holder, version=newest.version, committed_at=newest.committed_at)
    elif newest.is_mirror and not whole:
        # Only a mirror of the highest epoch is in this window: read deeper.
        return LeaseState(epoch, None, whole, True, latest)
    return LeaseState(epoch, newest, whole, True, latest)


def min_version(rows: Sequence[Any]) -> int:
    """The smallest commit version among history rows."""

    return min(int(row["version"]) for row in rows)


# ======================================================================== helpers


def error_text(error: BaseException) -> str:
    """The text of an exception and of every exception it was raised from."""

    parts: list[str] = []
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        parts.append(f"{type(current).__name__}: {current}")
        condition = getattr(current, "getCondition", None)
        if callable(condition):
            parts.append(str(condition() or ""))
        current = current.__cause__ or current.__context__
    return "\n".join(parts)


def is_commit_conflict(error: BaseException) -> bool:
    """Whether a Delta commit failed because a concurrent commit won."""

    text = error_text(error)
    return any(name in text for name in _CONFLICTS)


def is_concurrent_transaction(error: BaseException) -> bool:
    """Whether a commit failed with ConcurrentTransactionException (same appId won)."""

    text = error_text(error)
    return any(name in text for name in _CONCURRENT_TRANSACTION)


def is_create_race(error: BaseException) -> bool:
    """Whether a first create lost to another creator (the table exists now)."""

    text = error_text(error)
    return any(name in text for name in _ALREADY_EXISTS)


def _is_not_found(error: AnalysisException) -> bool:
    condition = error.getCondition() or ""
    if condition.startswith(_NOT_FOUND_CONDITIONS):
        return True
    text = str(error)
    return any(name in text for name in _NOT_FOUND_CONDITIONS)


def _now_utc() -> float:
    return datetime.now(UTC).timestamp()


def table_lease_key(spark: SparkSession, table_identifier: str) -> TableIdentity:
    """The identity a run's leases are deduplicated and sorted by (shared normaliser)."""

    catalog = spark.catalog.currentCatalog()
    known = {str(entry.name) for entry in spark.catalog.listCatalogs()}
    return identifier_identity(table_identifier, current_catalog=catalog, known_catalogs=known)


@dataclass(frozen=True, slots=True)
class _TableDetail:
    format: str
    properties: Mapping[str, str]

    @property
    def append_only(self) -> bool:
        return str(self.properties.get(APPEND_ONLY_PROPERTY, "")).strip().lower() == "true"


def _describe(spark: SparkSession, table_identifier: str) -> _TableDetail | None:
    try:
        row = spark.sql(  # pyright: ignore[reportUnknownMemberType]
            f"DESCRIBE DETAIL {table_identifier}"
        ).first()
    except AnalysisException as error:
        if _is_not_found(error):
            return None
        raise
    if row is None:
        return None
    properties = cast(dict[str, str] | None, row["properties"]) or {}
    return _TableDetail(format=str(row["format"] or ""), properties=dict(properties))


def check_lease_supported(
    spark: SparkSession, table_identifier: str, *, feed: str | None = None
) -> bool:
    """Raise HF-LOAD-025 when the target cannot hold a lease; False when it does not exist.

    A target that is not a Delta table, or that sets
    ``delta.setTransactionRetentionDuration`` (Delta would forget the lease
    token), is refused before anything is written.
    """

    return _supported_detail(spark, table_identifier, feed=feed) is not None


def _supported_detail(
    spark: SparkSession, table_identifier: str, *, feed: str | None = None
) -> _TableDetail | None:
    """``check_lease_supported`` that returns the table's detail (None: missing)."""

    detail = _describe(spark, table_identifier)
    if detail is None:
        return None
    if detail.format.lower() != "delta":
        raise DataFlowError(
            LoadErrors.TARGET_LEASE_UNSUPPORTED,
            feed=feed,
            target=table_identifier,
            reason=f"the target is a {detail.format or 'non-Delta'} table, not a Delta table",
        )
    if RETENTION_PROPERTY in detail.properties:
        raise DataFlowError(
            LoadErrors.TARGET_LEASE_UNSUPPORTED,
            feed=feed,
            target=table_identifier,
            reason=(
                f"the target sets {RETENTION_PROPERTY} = "
                f"{detail.properties[RETENTION_PROPERTY]!r}; unset it with ALTER TABLE "
                f"{table_identifier} UNSET TBLPROPERTIES ('{RETENTION_PROPERTY}')"
            ),
        )
    return detail


def _latest_version(spark: SparkSession, table_identifier: str) -> int:
    row = (
        spark.sql(f"DESCRIBE HISTORY {table_identifier} LIMIT 1")  # pyright: ignore[reportUnknownMemberType]
        .select("version")
        .first()
    )
    return -1 if row is None else int(row["version"])


def find_tagged_commit(
    spark: SparkSession, table_identifier: str, after: int, user_metadata: str
) -> int | None:
    """The version of the commit after ``after`` whose userMetadata is ``user_metadata``.

    None when there is none (Delta skipped the write). Call it after the commit
    returned. It reads the newest commits and, while the commit is not among
    them, reads deeper until the window reaches version ``after + 1`` or the
    start of the log, so commits that land while it reads (another writer, or
    this run's own heartbeat) cannot hide the commit it looks for.
    """

    depth = _TAGGED_FIRST_DEPTH
    while True:
        rows = (
            spark.sql(  # pyright: ignore[reportUnknownMemberType]
                f"DESCRIBE HISTORY {table_identifier} LIMIT {depth}"
            )
            .select("version", "userMetadata")
            .collect()
        )
        for row in rows:
            version = int(row["version"])
            if version > after and row["userMetadata"] == user_metadata:
                return version
        if len(rows) < depth or min_version(rows) <= after + 1:
            return None
        depth *= 4


def child_session(spark: SparkSession, confs: Mapping[str, str]) -> SparkSession:
    """A fresh child session (``spark.newSession()``) with ``confs`` set on it only.

    Delta does not reset these confs after a write, so use one child session per
    commit.
    """

    child = spark.newSession()
    # newSession() starts from the SparkContext's configuration only: it drops every
    # runtime SQL setting of the caller's session (time zone, ANSI mode, case
    # sensitivity, Delta table-property defaults, schema auto-merge, ...). A write in
    # the child must behave exactly as the same write in the caller's session, so the
    # caller's settings that differ in the child are copied first, and a setting the
    # caller unset is unset in the child too.
    wanted = {key: value for key, value in spark.conf.getAll.items() if value is not None}
    inherited = child.conf.getAll
    # A write to the target never skips a missing or corrupt staging or target file: it
    # would commit without those rows and still record the load's progress. Set only
    # when needed (off is Spark's default), and not through _copy_setting: a runtime
    # that refuses to switch a skip off fails the write.
    strict = dict.fromkeys((key for key in FILE_SKIP_SETTINGS if _is_on(wanted.get(key))), "false")
    confs = {**strict, **confs}
    wanted.update(confs)
    for key in inherited.keys() - wanted.keys():
        _copy_setting(child, key, None)
    for key, value in wanted.items():
        if key not in confs and inherited.get(key) != value:
            _copy_setting(child, key, value)
    for key, value in confs.items():
        child.conf.set(key, value)
    # The current catalog is not a setting. An address without a catalog means the
    # caller's current catalog, so the same name must resolve to the same table here.
    catalog = spark.catalog.currentCatalog()
    if child.catalog.currentCatalog() != catalog:
        child.catalog.setCurrentCatalog(catalog)
    return child


# Session settings under which Spark silently skips missing or corrupt files. A read with
# them on would silently lose rows, so the reads that decide what a load writes are made
# with them off.
FILE_SKIP_SETTINGS = ("spark.sql.files.ignoreMissingFiles", "spark.sql.files.ignoreCorruptFiles")


def _is_on(value: str | None) -> bool:
    return str(value).strip().lower() == "true"


# Serializes the brief session-setting changes of all loads in this process, so that
# overlapping loads (load_dispatcher runs feeds in threads) never restore each other's
# settings out of order. Re-entrant: a strict read may contain a time-travel read.
SESSION_SETTINGS_LOCK = threading.RLock()


def skips_files(spark: SparkSession) -> bool:
    """Whether the session silently skips missing or corrupt files.

    Read under the lock: another load of this process may have switched the settings off
    for a moment, and puts them back before it releases the lock.
    """

    with SESSION_SETTINGS_LOCK:
        return any(_is_on(spark.conf.get(key, "false")) for key in FILE_SKIP_SETTINGS)


def strict_session(spark: SparkSession) -> SparkSession:
    """``spark``, or a child session like it when ``spark`` skips missing or corrupt files."""

    if skips_files(spark):
        return child_session(spark, {})
    return spark


# Spark refuses these at runtime in every session: a static SQL setting or a Spark core
# setting given to the builder of an existing SparkContext. They have no effect on a
# query in the caller's session either, so the child does not need them.
_RUNTIME_REFUSALS = frozenset({"CANNOT_MODIFY_CONFIG", "CANNOT_MODIFY_STATIC_CONFIG"})


def _copy_setting(child: SparkSession, key: str, value: str | None) -> None:
    """Set ``key`` on the child, or unset it when the caller has no value (None)."""

    try:
        if value is None:
            child.conf.unset(key)
        else:
            child.conf.set(key, value)
    except AnalysisException as error:
        if (error.getCondition() or "") not in _RUNTIME_REFUSALS:
            raise
        _LOGGER.debug("Not copied to the fenced write's session (fixed at runtime): %s", key)


def quote_identifier_part(name: str) -> str:
    """One name part in backticks, with backticks inside doubled."""

    return "`" + name.replace("`", "``") + "`"


def _is_identity_refusal(error: AnalysisException) -> bool:
    condition = error.getCondition() or ""
    return condition.startswith(_IDENTITY_REFUSAL) or _IDENTITY_REFUSAL in str(error)


def commit_empty(
    spark: SparkSession,
    table_identifier: str,
    *,
    app_id: str,
    token: int,
    user_metadata: str,
    append_only: bool | None = None,
) -> int | None:
    """Commit a change-free commit that carries ``app_id``/``token``; its version, or None.

    None means Delta skipped the commit (the table's version for ``app_id`` is
    not below ``token``). The commit runs in a fresh child session whose
    ``write.txnAppId``, ``write.txnVersion`` and ``commitInfo.userMetadata``
    confs are set; the shared session is not changed. It is
    ``UPDATE <table> SET c = c WHERE false``: it changes no row and adds or
    removes no data file, so it writes no change-feed row. (An empty append
    writes an empty data file on an unpartitioned table.)

    Delta refuses UPDATE on a ``delta.appendOnly`` table, so there the commit is
    a blind ``INSERT INTO <table> (c) SELECT NULL WHERE false`` instead. It
    adds no row and no change-feed row, but on an unpartitioned table Delta
    writes one empty data file for it. ``append_only`` is the table's
    ``delta.appendOnly``; None reads it with ``DESCRIBE DETAIL``.

    The empty rows must not come from ``child.createDataFrame``: PySpark makes
    the session it is called on the active one and leaves it so. The caller's own
    later Delta writes through ``SparkSession.getActiveSession()`` would then
    carry this transaction id, and Delta would skip them without an error.

    The statement names one column ``c``. The catalog schema does not tell which
    columns are identity columns, which Delta refuses to name, so the columns
    are tried in order and a refusal for an identity column (nothing is
    committed then) moves on to the next one. A table whose every column is
    refused raises the last refusal.
    """

    if append_only is None:
        detail = _describe(spark, table_identifier)
        append_only = detail is not None and detail.append_only
    before = _latest_version(spark, table_identifier)
    child = child_session(
        spark,
        {
            TXN_APP_ID_CONF: app_id,
            TXN_VERSION_CONF: str(token),
            USER_METADATA_CONF: user_metadata,
        },
    )
    refusal: AnalysisException | None = None
    for column in child.table(table_identifier).schema.fields:
        name = quote_identifier_part(column.name)
        # Bandit B608 is suppressed: the column is quoted above and the table identifier
        # is the validated, quoted target address (as in base.py).
        if append_only:
            statement = f"INSERT INTO {table_identifier} ({name}) SELECT NULL WHERE false"  # nosec B608
        else:
            statement = f"UPDATE {table_identifier} SET {name} = {name} WHERE false"  # nosec B608
        try:
            child.sql(statement)  # pyright: ignore[reportUnknownMemberType]
        except AnalysisException as error:
            if not _is_identity_refusal(error):
                raise
            refusal = error
            continue
        return find_tagged_commit(spark, table_identifier, before, user_metadata)
    if refusal is not None:
        raise refusal
    raise ValueError(f"{table_identifier} has no column a lease commit can name")


# ======================================================================== fenced writes


@dataclass(slots=True)
class FencedWrite:
    """The token of one fenced data commit and the two ways to attach it.

    * ``options``: DataFrameWriter options ``txnAppId``, ``txnVersion`` and
      ``userMetadata``, for ``df.write...saveAsTable`` appends and overwrites of
      an existing target.
    * ``session()``: a fresh child session whose ``write.txnAppId``,
      ``write.txnVersion`` and ``commitInfo.userMetadata`` confs are set, for
      ``DeltaTable.forName(child, target).merge(...)``. Each call returns a new
      session.

    A first create (``TargetLease.fenced_create``) needs both: write a frame
    read in ``session()`` (for example ``child.table(staging)``) with the
    ``txnAppId``/``txnVersion`` options. Delta records neither the
    ``userMetadata`` option of a ``saveAsTable`` or ``writeTo`` create nor the
    session's txn confs on a create, only the txn options and the session's
    userMetadata conf.

    ``user_metadata`` is the epoch mirror ``handuflow:<run_id>:<uuid>;lease=<epoch>``
    (for a first create: the acquire record). After the commit,
    ``TargetLease.confirm`` finds it by that userMetadata. ``data_committed``
    (whether the load already committed data before this commit) is reported in
    the HF-LOAD-024 raised for this commit.
    """

    lease: TargetLease
    step: str
    token: int
    user_metadata: str
    before: int
    create: bool = False
    version: int | None = None
    started_at: float = 0.0
    data_committed: bool = False

    @property
    def options(self) -> dict[str, str]:
        return {
            "txnAppId": LEASE_APP_ID,
            "txnVersion": str(self.token),
            "userMetadata": self.user_metadata,
        }

    def session(self) -> SparkSession:
        return child_session(
            self.lease.spark,
            {
                TXN_APP_ID_CONF: LEASE_APP_ID,
                TXN_VERSION_CONF: str(self.token),
                USER_METADATA_CONF: self.user_metadata,
            },
        )


# ======================================================================== the lease


@dataclass(slots=True)
class _Validity:
    valid_until: float = 0.0
    lost: bool = False
    lost_reason: str | None = None
    new_epoch: int | None = None
    heartbeat_failures: int = 0
    heartbeats: int = 0
    # Every heartbeat attempt takes the next sequence, whether or not it succeeds:
    # an attempt can commit and then fail (the history read after it), and its
    # token must never be proposed again, or Delta would skip the retry.
    heartbeat_seq: int = 0


class TargetLease:
    """The lease of one run on one target table.

    ``acquire`` takes it (or records that the target does not exist yet, see
    ``deferred``); ``fenced_write``/``confirm`` attach the token to data commits;
    ``check`` and ``check_unfenced_step`` refuse a commit when the lease may be
    gone; ``renew`` is one heartbeat; ``release`` gives it back.

    ``clock`` (monotonic seconds), ``wall`` (UTC seconds since the Unix epoch)
    and ``sleep`` can be replaced in tests.
    """

    def __init__(
        self,
        spark: SparkSession,
        table_identifier: str,
        settings: LoadLeaseConfiguration,
        *,
        run_id: str,
        system_name: str = "",
        feeds: Iterable[str] = (),
        logger: logging.Logger | None = None,
        clock: Callable[[], float] = time.monotonic,
        wall: Callable[[], float] = _now_utc,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.spark = spark
        self.table_identifier = table_identifier
        self.settings = settings
        self.run_id = run_id
        self.system_name = system_name
        self.feeds = tuple(feeds)
        self.logger = logger or _LOGGER
        self._clock = clock
        self._wall = wall
        self._sleep = sleep
        self._lock = threading.Lock()
        # Held around a heartbeat's and the release's commit: a release waits
        # for a heartbeat in flight, and no heartbeat starts after the release.
        self._commit_lock = threading.Lock()
        self._append_only: bool | None = None
        # Off once Delta's transaction class proved unusable here: SQL renews from then on.
        self._renews_on_driver = True
        self._driver_refusals = 0
        self._validity = _Validity()
        self._abandoned_nonces: set[str] = set()
        self.epoch: int | None = None
        self.seq = 0
        self.deferred = False
        self.released = False
        self.waited_seconds = 0.0
        self.taken_over_from: str | None = None
        self.commits = 0
        self.release_error: BaseException | None = None

    # ---------------------------------------------------------------- state

    @property
    def held(self) -> bool:
        """Whether this run holds an epoch it has not released or lost."""

        with self._lock:
            return self.epoch is not None and not self.released and not self._validity.lost

    @property
    def lost(self) -> bool:
        with self._lock:
            return self._validity.lost

    @property
    def lost_reason(self) -> str | None:
        with self._lock:
            return self._validity.lost_reason

    @property
    def valid_until(self) -> float:
        """Monotonic time until which no other run can take the lease over."""

        with self._lock:
            return self._validity.valid_until

    @property
    def heartbeat_failures(self) -> int:
        with self._lock:
            return self._validity.heartbeat_failures

    def mark_lost(self, reason: str, new_epoch: int | None = None) -> None:
        """Record that this run can no longer prove it holds the lease."""

        with self._lock:
            if not self._validity.lost:
                self._validity.lost = True
                self._validity.lost_reason = reason
                self._validity.new_epoch = new_epoch
        self.logger.warning(
            "Lease on %s (epoch %s) of run %s is lost: %s",
            self.table_identifier,
            self.epoch,
            self.run_id,
            reason,
        )

    def read_state(self) -> LeaseState:
        return read_lease_state(self.spark, self.table_identifier, self.settings.history_window)

    def _record(self, op: str, epoch: int, **extra: Any) -> str:
        body: dict[str, Any] = {
            "op": op,
            "epoch": epoch,
            "run_id": self.run_id,
            "system_name": self.system_name,
            "feeds": list(self.feeds),
            "host": socket.gethostname(),
            "pid": os.getpid(),
            "application_id": self.spark.conf.get("spark.app.id", None),
            "duration_s": self.settings.duration_seconds,
            "nonce": uuid.uuid4().hex,
        }
        body.update({key: value for key, value in extra.items() if value is not None})
        return RECORD_PREFIX + json.dumps(body, sort_keys=True)

    @staticmethod
    def _nonce(user_metadata: str) -> str:
        return str(json.loads(user_metadata[len(RECORD_PREFIX) :])["nonce"])

    # -------------------------------------------------------------- acquire

    def acquire(self, *, deadline: float | None = None) -> None:
        """Take the lease, waiting for a live holder until ``deadline`` (monotonic).

        Without a deadline the wait budget is ``settings.wait_seconds`` from now.
        A target that does not exist cannot hold a lease: ``deferred`` is set and
        the first create must use ``fenced_create``. Raises HF-LOAD-023
        TARGET_LEASE_HELD when a live holder outlasts the budget, HF-LOAD-025
        TARGET_LEASE_UNSUPPORTED for a target that cannot hold a lease, and
        HF-LOAD-024 TARGET_LEASE_LOST when every acquire commit returned after
        its validity deadline.
        """

        if self.epoch is not None:
            raise RuntimeError(f"lease on {self.table_identifier} is already acquired")
        started = self._clock()
        if deadline is None:
            deadline = started + self.settings.wait_seconds
        first_seen: dict[tuple[int, int], float] = {}
        skipped = 0
        late = 0
        while True:
            t0 = self._clock()
            detail = _supported_detail(self.spark, self.table_identifier, feed=self._feed())
            if detail is None:
                self.deferred = True
                self.logger.info(
                    "Target %s does not exist yet; its first create takes the lease.",
                    self.table_identifier,
                )
                return
            self._append_only = detail.append_only
            state = self.read_state()
            record = state.record
            takeover: LeaseRecord | None = None
            # ``not state.is_free`` implies a record; the explicit check keeps that
            # true under ``python -O`` too.
            if record is not None and not state.is_free and not self._is_abandoned(record):
                seen = first_seen.setdefault((record.version, record.epoch), self._clock())
                if not self._expired(record, seen):
                    if self._clock() >= deadline:
                        raise self._held_error(record, started)
                    # A live holder explains earlier skipped or late proposals:
                    # they count towards their limits only between holders.
                    skipped = late = 0
                    self._wait(deadline)
                    continue
                takeover = record
            outcome = self._propose(state, t0, takeover)
            if outcome == "held":
                self.waited_seconds = max(0.0, t0 - started)
                if takeover is not None:
                    self.taken_over_from = takeover.run_id
                    self.logger.warning(
                        "Run %s took over the lease on %s from run %s (epoch %d, host %s): "
                        "no sign of life for its lease duration plus the skew allowance.",
                        self.run_id,
                        self.table_identifier,
                        takeover.run_id,
                        takeover.epoch,
                        takeover.host,
                    )
                self.logger.info(
                    "Run %s holds the lease on %s, epoch %d.",
                    self.run_id,
                    self.table_identifier,
                    self.epoch,
                )
                return
            if outcome == "late":
                late += 1
                if late >= _MAX_LATE_ACQUIRES:
                    raise DataFlowError(
                        LoadErrors.TARGET_LEASE_LOST,
                        feed=self._feed(),
                        target=self.table_identifier,
                        step="acquire",
                        data_committed=False,
                        new_epoch=None,
                        reason=(
                            f"{late} acquire commits returned after their validity deadline "
                            f"({self.settings.duration_seconds} s lease, "
                            f"{self.settings.acquire_margin_seconds} s acquire margin)"
                        ),
                    )
                continue
            if outcome == "skipped":
                skipped += 1
                if skipped >= _MAX_SKIPPED_PROPOSALS:
                    raise DataFlowError(
                        LoadErrors.TARGET_LEASE_UNSUPPORTED,
                        feed=self._feed(),
                        target=self.table_identifier,
                        reason=(
                            "Delta skipped every acquire commit, but the target's history "
                            "shows no newer lease record: its lease token is above every "
                            "recorded epoch"
                        ),
                    )
            # "conflict" or "skipped": another acquirer won or the read was stale;
            # the next round re-reads the history.

    def _feed(self) -> str | None:
        return ",".join(self.feeds) or None

    def _is_abandoned(self, record: LeaseRecord | None) -> bool:
        return record is not None and record.nonce in self._abandoned_nonces

    def _expired(self, record: LeaseRecord, first_seen: float) -> bool:
        """Expiry rules (i) own monotonic observation and (ii) commit timestamp."""

        duration = (
            record.duration_s if record.duration_s is not None else self.settings.duration_seconds
        )
        limit = duration + self.settings.skew_allowance_seconds
        if self._clock() - first_seen >= limit:
            return True
        return record.committed_at > 0 and self._wall() - record.committed_at > limit

    def _wait(self, deadline: float) -> None:
        # Bandit B311 is suppressed: the random value only jitters the poll interval.
        pause = self.settings.poll_seconds * random.uniform(0.8, 1.2)  # noqa: S311  # nosec B311
        self._sleep(max(0.0, min(pause, deadline - self._clock())))

    def _held_error(self, record: LeaseRecord, started: float) -> DataFlowError:
        duration = (
            record.duration_s if record.duration_s is not None else self.settings.duration_seconds
        )
        expires_in = (
            round(record.committed_at + duration - self._wall(), 1)
            if record.committed_at > 0
            else None
        )
        return DataFlowError(
            LoadErrors.TARGET_LEASE_HELD,
            feed=self._feed(),
            target=self.table_identifier,
            holder_run_id=record.run_id,
            holder_host=record.host,
            epoch=record.epoch,
            acquired_at=record.acquired_at,
            estimated_expiry_seconds=expires_in,
            waited_seconds=round(self._clock() - started, 1),
            break_call=(
                f"handuflow.break_target_lease(spark, {self.table_identifier!r}, "
                "reason='<why the holder is known to be gone>')"
            ),
        )

    def _propose(self, state: LeaseState, t0: float, takeover: LeaseRecord | None) -> str:
        """One acquire commit at the next epoch (upward search on a forgotten history).

        Returns ``held``, ``late`` (committed after the acquire deadline),
        ``skipped`` (Delta skipped it, though the history shows lease records) or
        ``conflict`` (another commit won; re-read and decide again).
        """

        epoch = state.epoch + 1
        while True:
            metadata = self._record(
                OP_ACQUIRE,
                epoch,
                acquired_at=datetime.fromtimestamp(self._wall(), UTC).isoformat(),
                taken_over_from=takeover.run_id if takeover is not None else None,
            )
            try:
                version = commit_empty(
                    self.spark,
                    self.table_identifier,
                    app_id=LEASE_APP_ID,
                    token=lease_token(epoch),
                    user_metadata=metadata,
                    append_only=self._append_only,
                )
            except Exception as error:
                if is_commit_conflict(error):
                    return "conflict"
                raise self._unsupported(error, "an acquire commit failed") from error
            if version is not None:
                with self._lock:
                    self.commits += 1
                if self._clock() > t0 + self.settings.duration_seconds - (
                    self.settings.acquire_margin_seconds
                ):
                    self._abandoned_nonces.add(self._nonce(metadata))
                    self.logger.warning(
                        "Acquire of %s at epoch %d returned after its validity deadline; "
                        "it is not treated as held.",
                        self.table_identifier,
                        epoch,
                    )
                    return "late"
                with self._lock:
                    self.epoch = epoch
                    self.seq = 0
                    self._validity = _Validity(valid_until=t0 + self.settings.duration_seconds)
                return "held"
            if state.has_lease_history or not state.whole_log:
                return "skipped"
            # The history read showed no lease record or mirror, yet Delta skipped
            # the proposal. Either another acquirer committed after that read (its
            # record is visible now, because the skip saw its token), or log
            # cleanup removed the records of an old lease. Re-read: only a history
            # that still shows no lease at all is searched upward. Every upward
            # search proposes the same epochs (1, 2, 4, ...), so two searchers meet
            # at the same epoch and Delta lets only one of them commit it.
            state = self.read_state()
            if state.has_lease_history or not state.whole_log:
                return "conflict"
            if epoch >= MAX_EPOCH:
                return "skipped"
            epoch = min(MAX_EPOCH, epoch * 2)

    def _unsupported(self, error: BaseException, what: str) -> DataFlowError:
        condition = getattr(error, "getCondition", None)
        detail = str(condition() or "") if callable(condition) else ""
        return DataFlowError(
            LoadErrors.TARGET_LEASE_UNSUPPORTED,
            cause=error if isinstance(error, Exception) else None,
            feed=self._feed(),
            target=self.table_identifier,
            reason=f"{what}: {type(error).__name__}" + (f" [{detail}]" if detail else ""),
        )

    # ---------------------------------------------------------------- checks

    def _lost_error(self, step: str, reason: str, *, data_committed: bool) -> DataFlowError:
        with self._lock:
            new_epoch = self._validity.new_epoch
        return DataFlowError(
            LoadErrors.TARGET_LEASE_LOST,
            feed=self._feed(),
            target=self.table_identifier,
            step=step,
            data_committed=data_committed,
            epoch=self.epoch,
            new_epoch=new_epoch,
            reason=reason,
        )

    def _remaining(self) -> float:
        with self._lock:
            return self._validity.valid_until - self._clock()

    def check(self, step: str, *, data_committed: bool = False) -> None:
        """Local validity check before a commit: HF-LOAD-024 when the lease may be gone.

        The lease must not be lost, released or missing, and at least
        ``commit_margin_seconds`` of local validity must remain. When too little is
        left, the lease is renewed here first: heartbeats can have been held up (a
        paused driver, a store that did not answer, a renewal with SQL behind a stage that
        fills every task slot) although the run is healthy. The renewal proves that no
        other run took the lease meanwhile.
        """

        for _attempt in range(MAX_CHECK_RENEWALS):
            with self._lock:
                usable = self.epoch is not None and not self.released and not self._validity.lost
            if not usable or self._remaining() >= self.settings.commit_margin_seconds:
                break
            # Bounded, so that a heartbeat that hangs cannot hang the load as well.
            if not self._commit_lock.acquire(timeout=self.settings.duration_seconds):
                break
            try:
                # A heartbeat that was in flight may have renewed it by now.
                if self._remaining() < self.settings.commit_margin_seconds:
                    self._renew()
            finally:
                self._commit_lock.release()
        self._check_validity(step, data_committed=data_committed)

    def _check_validity(self, step: str, *, data_committed: bool) -> None:
        with self._lock:
            epoch = self.epoch
            released = self.released
            lost = self._validity.lost
            reason = self._validity.lost_reason
            remaining = self._validity.valid_until - self._clock()
        if epoch is None:
            raise self._lost_error(step, "this run holds no lease", data_committed=data_committed)
        if released:
            raise self._lost_error(step, "the lease was released", data_committed=data_committed)
        if lost:
            raise self._lost_error(step, reason or "lost", data_committed=data_committed)
        if remaining < self.settings.commit_margin_seconds:
            reason = (
                f"only {max(remaining, 0.0):.1f} s of lease validity remain, below the "
                f"{self.settings.commit_margin_seconds} s commit margin"
            )
            raise self._lost_error(step, reason, data_committed=data_committed)

    def check_unfenced_step(self, step: str, *, data_committed: bool = False) -> None:
        """Lease check before a commit Delta cannot fence (ALTER, OPTIMIZE, VACUUM).

        ``check`` plus a history read: a newer epoch or a break record marks the
        lease lost and raises HF-LOAD-024.
        """

        self.check(step, data_committed=data_committed)
        self._verify_state(step, data_committed=data_committed)

    @contextmanager
    def renewals_paused(self, step: str) -> Iterator[None]:
        """No renewal commits meanwhile: Delta refuses a RESTORE when any commit lands.

        Keep it to one statement. A renewal that is due waits, and is made afterwards. The
        lease is verified once no renewal is in flight: waiting for one can take so long that
        another run took the lease over.
        """

        if not self._commit_lock.acquire(timeout=self.settings.duration_seconds):
            raise self._lost_error(step, "a renewal does not come back", data_committed=False)
        try:
            self._check_validity(step, data_committed=False)
            self._verify_state(step, data_committed=False)
            yield
        finally:
            self._commit_lock.release()

    def _verify_state(self, step: str, *, data_committed: bool) -> None:
        state = self.read_state()
        if self.epoch is None:
            raise RuntimeError(f"lease on {self.table_identifier}: {step} checked without an epoch")
        if state.epoch > self.epoch:
            reason = f"another run holds epoch {state.epoch}"
            self.mark_lost(reason, state.epoch)
            raise self._lost_error(step, reason, data_committed=data_committed)
        if state.record is not None and state.record.op == OP_BREAK:
            reason = "an operator broke the lease"
            self.mark_lost(reason, state.epoch)
            raise self._lost_error(step, reason, data_committed=data_committed)

    def _next_token(self, step: str) -> int:
        with self._lock:
            if self.epoch is None:
                raise self._lost_error(step, "this run holds no lease", data_committed=False)
            if self.seq >= MAX_SEQ:
                raise self._lost_error(
                    step, "the lease's commit sequence is exhausted", data_committed=False
                )
            self.seq += 1
            return lease_token(self.epoch, self.seq)

    # ---------------------------------------------------------- fenced writes

    def fenced_write(
        self, step: str, *, data_committed: bool = False, rewrite: bool = False
    ) -> FencedWrite:
        """Prepare one fenced data commit: lease check, next token, epoch mirror.

        ``rewrite`` marks a commit that changes no row (``mirror_user_metadata``).

        Attach ``FencedWrite.options`` or use ``FencedWrite.session()``, then call
        ``confirm`` after the commit or ``commit_failed`` when it raised (or use
        ``fenced`` as a context manager).
        """

        self.check(step, data_committed=data_committed)
        token = self._next_token(step)
        return FencedWrite(
            lease=self,
            step=step,
            token=token,
            user_metadata=mirror_user_metadata(self.run_id, token_epoch(token), rewrite=rewrite),
            before=_latest_version(self.spark, self.table_identifier),
            started_at=self._clock(),
            data_committed=data_committed,
        )

    def fenced_create(self, step: str = "create") -> FencedWrite:
        """Prepare the first create of a missing target; the creating commit is the acquire.

        The token is ``1 << 20`` and the userMetadata is the acquire record of
        epoch 1. Requires ``deferred``. After the create, ``confirm`` makes this run
        the holder of epoch 1 (or raises HF-LOAD-024 when it returned after the
        acquire deadline). A create that lost to another creator raises an error
        for which ``is_create_race`` is true; acquire the lease normally then.
        """

        if not self.deferred or self.epoch is not None:
            raise RuntimeError(f"{self.table_identifier} is not a deferred (missing) target")
        metadata = self._record(
            OP_ACQUIRE, 1, acquired_at=datetime.fromtimestamp(self._wall(), UTC).isoformat()
        )
        return FencedWrite(
            lease=self,
            step=step,
            token=lease_token(1),
            user_metadata=metadata,
            before=-1,
            create=True,
            started_at=self._clock(),
        )

    def confirm(self, write: FencedWrite) -> int:
        """The version of a fenced commit; HF-LOAD-024 when Delta skipped it."""

        version = find_tagged_commit(
            self.spark, self.table_identifier, write.before, write.user_metadata
        )
        if version is None:
            reason = "Delta skipped the commit: the target holds a newer lease token"
            self.mark_lost(reason)
            raise self._lost_error(write.step, reason, data_committed=write.data_committed)
        write.version = version
        if write.create:
            if self._clock() > write.started_at + self.settings.duration_seconds - (
                self.settings.acquire_margin_seconds
            ):
                reason = "the creating commit (the acquire) returned after its validity deadline"
                with self._lock:
                    self.epoch = 1
                    self.deferred = False
                self.mark_lost(reason)
                raise self._lost_error(write.step, reason, data_committed=True)
            with self._lock:
                self.epoch = 1
                self.seq = 0
                self.deferred = False
                self._validity = _Validity(
                    valid_until=write.started_at + self.settings.duration_seconds
                )
                self.commits += 1
            self.logger.info(
                "Run %s created %s; the create holds the lease, epoch 1.",
                self.run_id,
                self.table_identifier,
            )
        return version

    def commit_failed(self, write: FencedWrite, error: BaseException) -> None:
        """Map a failed fenced commit: HF-LOAD-024 if the lease is gone, else re-raise.

        On a Delta commit conflict (``is_commit_conflict``: ConcurrentTransaction
        when a commit with the same appId won, or ConcurrentAppend,
        ConcurrentDeleteRead and the like, which Delta checks first when the new
        holder already wrote data) the lease is re-read, and a newer epoch (or a
        break) makes it HF-LOAD-024, raised from the original error. Every other
        error, and a conflict while this run still holds the lease, is re-raised
        unchanged for the caller to map (for example to HF-LOAD-022
        CONCURRENT_LOAD).
        """

        mapped = self._map_commit_error(write, error)
        if mapped is not None:
            raise mapped from error
        raise error

    def _map_commit_error(self, write: FencedWrite, error: BaseException) -> DataFlowError | None:
        if write.create or not is_commit_conflict(error):
            return None
        state = self.read_state()
        if self.epoch is None:
            raise RuntimeError(f"lease on {self.table_identifier}: commit mapped without an epoch")
        if state.epoch > self.epoch or (state.record is not None and state.record.op == OP_BREAK):
            reason = f"a commit of epoch {state.epoch} won while this commit was in flight"
            self.mark_lost(reason, state.epoch)
            return self._lost_error(write.step, reason, data_committed=write.data_committed)
        return None

    def fenced(self, step: str, *, data_committed: bool = False) -> _FencedContext:
        """Context manager around ``fenced_write``/``confirm``/``commit_failed``.

        ``with lease.fenced("append") as write: df.write.options(**write.options)...``;
        ``write.version`` is set once the block has exited without an error.
        """

        return _FencedContext(self, self.fenced_write(step, data_committed=data_committed))

    # ---------------------------------------------------------------- renew

    def renew(self) -> bool:
        """One heartbeat: a change-free commit on the heartbeat appId, then a state read.

        True when it renewed. A skipped heartbeat, a newer epoch or a break
        record marks the lease lost. A failed heartbeat is logged at WARNING and
        counted; ``MAX_HEARTBEAT_FAILURES`` failures in a row mark the lease lost.
        A heartbeat and the release never overlap: once the release has started,
        a heartbeat does nothing and returns False.
        """

        with self._commit_lock:
            return self._renew()

    def _renew(self) -> bool:
        beat = self._next_beat()
        if beat is None:
            return False
        epoch, sequence = beat
        sent = self._clock()
        try:
            renewed = None
            if self._renews_on_driver:
                renewed = self._renew_on_driver(epoch, sequence)
                if renewed is None:
                    # The commit may have landed all the same: its token is not used again.
                    beat = self._next_beat()
                    if beat is None:
                        return False
                    epoch, sequence = beat
                    sent = self._clock()
            if renewed is None:
                renewed = self._renew_with_sql(epoch, sequence)
        except DriverCommitHangs as error:
            # Not a refusal: the lease stays valid as long as it was, and the next
            # heartbeat (or the check before a commit) tries again.
            self.logger.warning(
                "Heartbeat %d of the lease on %s: %s", sequence, self.table_identifier, error
            )
            return False
        except Exception as error:
            with self._lock:
                self._validity.heartbeat_failures += 1
                failures = self._validity.heartbeat_failures
            self.logger.warning(
                "Heartbeat %d of the lease on %s failed (%d in a row): %s",
                sequence,
                self.table_identifier,
                failures,
                error,
            )
            if failures >= MAX_HEARTBEAT_FAILURES:
                self.mark_lost(f"{failures} heartbeats in a row failed")
            return False
        version, newest_epoch, broken = renewed
        if version is None:
            self.mark_lost("Delta skipped the heartbeat: a newer lease exists")
            return False
        with self._lock:
            self.commits += 1
            self._validity.heartbeats += 1
            self._validity.heartbeat_failures = 0
        if newest_epoch > epoch or broken:
            self.mark_lost(f"another run holds epoch {newest_epoch}", newest_epoch)
            return False
        with self._lock:
            if not self._validity.lost:
                self._validity.valid_until = sent + self.settings.duration_seconds
        return True

    def _next_beat(self) -> tuple[int, int] | None:
        """The epoch and a heartbeat sequence never used before; None when none may follow."""

        with self._lock:
            if self.epoch is None or self.released or self._validity.lost:
                return None
            epoch = self.epoch
            self._validity.heartbeat_seq += 1
            beat = self._validity.heartbeat_seq
        if beat > MAX_SEQ:
            # The heartbeat token of this epoch is exhausted: a renewal would reuse
            # the last token and Delta would skip it, so the run could no longer
            # prove it is live. Say so instead of skipping silently.
            self.mark_lost(
                f"the heartbeat sequence of epoch {epoch} is exhausted "
                f"({MAX_SEQ} renewals); the lease can no longer be renewed"
            )
            return None
        return epoch, beat

    def _renew_on_driver(self, epoch: int, beat: int) -> tuple[int | None, int, bool] | None:
        """One renewal without a Spark task: (version, newest epoch, broken).

        None when it cannot be made here. A break takes a new epoch (``break_target_lease``),
        so the newest epoch shows it as well.
        """

        try:
            done = renew_on_driver(
                child_session(self.spark, {FILES_IN_CHECKSUM_CONF: "false"}),
                self.table_identifier,
                heartbeat_app_id=HEARTBEAT_APP_ID,
                lease_app_id=LEASE_APP_ID,
                token=lease_token(epoch, beat),
                user_metadata=self._record(OP_RENEW, epoch),
                timeout=max(MIN_RENEWAL_TIMEOUT, self.settings.heartbeat_interval_seconds),
            )
        except DriverCommitHangs:
            raise
        except Exception as error:
            if not isinstance(error, DriverCommitUnavailable) and is_commit_conflict(error):
                raise
            # SQL makes this renewal. A store that did not answer once is no reason to do
            # without the driver's renewals; a class that is not there is.
            self._driver_refusals += 1
            self._renews_on_driver = self._driver_refusals < MAX_HEARTBEAT_FAILURES
            self.logger.info(
                "The lease on %s is renewed with SQL%s: %s",
                self.table_identifier,
                "" if self._renews_on_driver else " from now on",
                error,
            )
            return None
        self._driver_refusals = 0
        newest = epoch if done.lease_token is None else token_epoch(done.lease_token)
        return done.version, newest, False

    def _renew_with_sql(self, epoch: int, beat: int) -> tuple[int | None, int, bool]:
        """One renewal with a SQL statement and a history read, both of them Spark jobs."""

        version = commit_empty(
            self.spark,
            self.table_identifier,
            app_id=HEARTBEAT_APP_ID,
            token=lease_token(epoch, beat),
            user_metadata=self._record(OP_RENEW, epoch),
            append_only=self._append_only,
        )
        if version is None:
            return None, epoch, False
        state = self.read_state()
        broken = state.record is not None and state.record.op == OP_BREAK
        return version, state.epoch, broken

    # --------------------------------------------------------------- release

    def release(self, error: BaseException | None = None) -> bool:
        """Give the lease back with a release record at the next token.

        True when the release commit landed. Nothing is written when this run
        holds no epoch or lost it. A release that fails or is skipped is logged at
        WARNING, kept in ``release_error`` and, when ``error`` (the run's original
        error) is given, attached to it with ``add_note``; it is never raised, so it
        cannot replace the original error, and the lease then simply expires. A
        heartbeat in flight is waited for first. A renewal that did not return in time can
        still land after the release record; readers ignore it (``_read_history``).
        """

        with self._commit_lock:
            return self._release(error)

    def _release(self, error: BaseException | None) -> bool:
        with self._lock:
            if self.epoch is None or self.released:
                return False
            if self._validity.lost:
                self.released = True
                return False
            epoch = self.epoch
        try:
            token = self._next_token("release")
            version = commit_empty(
                self.spark,
                self.table_identifier,
                app_id=LEASE_APP_ID,
                token=token,
                user_metadata=self._record(OP_RELEASE, epoch),
                append_only=self._append_only,
            )
        except Exception as failure:
            self._release_failed(failure, error)
            return False
        with self._lock:
            self.released = True
        if version is None:
            self._release_failed(
                RuntimeError("Delta skipped the release: a newer lease exists"), error
            )
            return False
        with self._lock:
            self.commits += 1
        self.logger.info(
            "Run %s released the lease on %s, epoch %d.",
            self.run_id,
            self.table_identifier,
            epoch,
        )
        return True

    def _release_failed(self, failure: BaseException, error: BaseException | None) -> None:
        self.release_error = failure
        with self._lock:
            self.released = True
        message = (
            f"Release of the lease on {self.table_identifier} (epoch {self.epoch}) failed: "
            f"{type(failure).__name__}: {failure}; the lease expires on its own."
        )
        self.logger.warning(message)
        if error is not None:
            error.add_note(message)


class _FencedContext:
    def __init__(self, lease: TargetLease, write: FencedWrite) -> None:
        self.lease = lease
        self.write = write

    def __enter__(self) -> FencedWrite:
        return self.write

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if exc is None:
            self.lease.confirm(self.write)
            return
        if isinstance(exc, Exception):
            mapped = self.lease._map_commit_error(  # pyright: ignore[reportPrivateUsage]
                self.write, exc
            )
            if mapped is not None:
                raise mapped from exc


# ============================================================== heartbeat


class LeaseHeartbeat:
    """A daemon thread that renews leases every ``interval_seconds``.

    ``RunLeases.start_heartbeat`` uses a third of the lease duration. The thread
    runs off the critical path: a load never waits for it. Each renewal is
    ``TargetLease.renew`` (failures are counted there). ``stop`` ends the thread
    and waits for the renewals in progress to finish (up to ``timeout``).

    A renewal is a commit and a history read, seconds on a slow store, so up to
    ``MAX_PARALLEL_RENEWALS`` leases are renewed at once: one after the other, a pass over
    hundreds of targets would outlast the leases. A renewal that hangs holds only its own
    lease back. ``leases`` is read again for every pass, so leases may be added.
    """

    def __init__(
        self,
        leases: Collection[TargetLease],
        interval_seconds: float,
        *,
        name: str = "handuflow-lease-heartbeat",
    ) -> None:
        self._leases = leases
        self._interval = interval_seconds
        self._name = name
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name=name, daemon=True)

    def start(self) -> LeaseHeartbeat:
        self._thread.start()
        return self

    @property
    def running(self) -> bool:
        return self._thread.is_alive()

    def _run(self) -> None:
        in_progress: dict[int, Future[None]] = {}
        with ThreadPoolExecutor(MAX_PARALLEL_RENEWALS, f"{self._name}-renew") as pool:
            while not self._stop.wait(self._interval):
                for lease in list(self._leases):
                    earlier = in_progress.get(id(lease))
                    if earlier is None or earlier.done():
                        in_progress[id(lease)] = pool.submit(self._renew, lease)

    def _renew(self, lease: TargetLease) -> None:
        if self._stop.is_set():
            return
        try:
            lease.renew()
        except Exception:  # noqa: BLE001 - renew() counts failed commits; this is a defect
            _LOGGER.exception("A renewal of the lease on %s stopped", lease.table_identifier)

    def stop(self, timeout: float | None = None) -> None:
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join(timeout)


# ============================================================== run leases


@dataclass(slots=True)
class RunLeases:
    """All target leases of one run: acquired in sorted order, released in reverse.

    Every run sorts its targets by the shared table identity, so two runs never
    wait on each other in opposite orders. The heartbeat starts with the first
    acquire: taking the leases of many targets, or waiting for one of them, can take
    longer than the leases taken first last. A target named twice (aliases the
    normaliser maps to one identity) gets one lease, recording the feeds listed
    under every alias. When an acquire fails, the
    leases already taken are released in reverse order and the error is raised.
    Used as a context manager, every lease is released on every exit path and a
    failed release is only attached to the original error as a note.
    """

    spark: SparkSession
    targets: Sequence[str]
    settings: LoadLeaseConfiguration
    run_id: str
    system_name: str = ""
    feeds_by_target: Mapping[str, Sequence[str]] = field(default_factory=dict)
    logger: logging.Logger | None = None
    wait_seconds: float | None = None
    clock: Callable[[], float] = time.monotonic
    leases: dict[TableIdentity, TargetLease] = field(default_factory=dict)
    heartbeat: LeaseHeartbeat | None = None

    def acquire_all(self) -> RunLeases:
        wait = self.settings.wait_seconds if self.wait_seconds is None else self.wait_seconds
        deadline = self.clock() + wait
        keyed: dict[TableIdentity, str] = {}
        feeds: dict[TableIdentity, list[str]] = {}
        for target in self.targets:
            key = table_lease_key(self.spark, target)
            keyed.setdefault(key, target)
            merged = feeds.setdefault(key, [])
            for feed in self.feeds_by_target.get(target, ()):
                if feed not in merged:
                    merged.append(feed)
        try:
            self.start_heartbeat()
            for key in sorted(keyed):
                target = keyed[key]
                lease = TargetLease(
                    self.spark,
                    target,
                    self.settings,
                    run_id=self.run_id,
                    system_name=self.system_name,
                    feeds=feeds[key],
                    logger=self.logger,
                    clock=self.clock,
                )
                self.leases[key] = lease
                lease.acquire(deadline=deadline)
        except BaseException as error:
            self.release_all(error)
            raise
        return self

    def get(self, table_identifier: str) -> TargetLease:
        return self.leases[table_lease_key(self.spark, table_identifier)]

    def __iter__(self) -> Iterator[TargetLease]:
        return iter(self.leases.values())

    def start_heartbeat(self) -> LeaseHeartbeat:
        """Start renewing the leases; the running heartbeat when there is one."""

        if self.heartbeat is None or not self.heartbeat.running:
            self.heartbeat = LeaseHeartbeat(
                self.leases.values(), self.settings.heartbeat_interval_seconds
            ).start()
        return self.heartbeat

    def release_all(self, error: BaseException | None = None) -> None:
        """Stop the heartbeat, then release every lease in reverse acquire order."""

        if self.heartbeat is not None:
            self.heartbeat.stop()
        for lease in reversed(list(self.leases.values())):
            lease.release(error)

    def __enter__(self) -> RunLeases:
        return self.acquire_all()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.release_all(exc)


# ============================================================== operator helpers


def break_target_lease(
    spark: SparkSession,
    table_identifier: str,
    reason: str,
    *,
    history_window: int = 50,
    logger: logging.Logger | None = None,
) -> int:
    """Break the lease on a target: a forced acquire at the next epoch, then a release.

    The holder is fenced at once: its next fenced commit is skipped or fails, and
    it ends with HF-LOAD-024 TARGET_LEASE_LOST. Returns the epoch of the break.
    Use it only when the holder is known to be gone or must be stopped.
    """

    if not reason or not reason.strip():
        raise ValueError("a reason is required to break a lease")
    log = logger or _LOGGER
    detail = _supported_detail(spark, table_identifier)
    if detail is None:
        raise DataFlowError(
            LoadErrors.TARGET_LEASE_UNSUPPORTED,
            target=table_identifier,
            reason="the target does not exist",
        )
    settings = LoadLeaseConfiguration(history_window=history_window, duration_seconds=0)
    breaker = TargetLease(
        spark, table_identifier, settings, run_id=f"break:{uuid.uuid4()}", logger=log
    )
    attempts = 0
    state = breaker.read_state()
    epoch = state.epoch + 1
    while attempts < _MAX_BREAK_ATTEMPTS:
        try:
            version = commit_empty(
                spark,
                table_identifier,
                app_id=LEASE_APP_ID,
                token=lease_token(epoch),
                user_metadata=breaker._record(  # pyright: ignore[reportPrivateUsage]
                    OP_BREAK,
                    epoch,
                    reason=reason,
                    taken_over_from=state.record.run_id if state.record is not None else None,
                ),
                append_only=detail.append_only,
            )
        except Exception as error:
            if not is_commit_conflict(error):
                raise
            version = None
        if version is None:
            fresh = breaker.read_state()
            if (
                not state.has_lease_history
                and state.whole_log
                and not fresh.has_lease_history
                and fresh.whole_log
                and epoch < MAX_EPOCH
            ):
                # No lease record anywhere, yet Delta skipped the break: the
                # records of an old lease were cleaned up. Search upward (as the
                # acquire does); a skipped proposal commits nothing.
                epoch = min(MAX_EPOCH, epoch * 2)
                continue
            attempts += 1
            state = fresh
            epoch = state.epoch + 1
            continue
        release = commit_empty(
            spark,
            table_identifier,
            app_id=LEASE_APP_ID,
            token=lease_token(epoch, 1),
            user_metadata=breaker._record(  # pyright: ignore[reportPrivateUsage]
                OP_RELEASE, epoch, reason=reason
            ),
            append_only=detail.append_only,
        )
        log.warning(
            "Lease on %s broken at epoch %d (release %s): %s",
            table_identifier,
            epoch,
            "written" if release is not None else "skipped by a newer acquire",
            reason,
        )
        return epoch
    raise DataFlowError(
        LoadErrors.TARGET_LEASE_HELD,
        target=table_identifier,
        reason=f"{_MAX_BREAK_ATTEMPTS} break attempts lost to concurrent acquires",
    )


def lease_status(
    spark: SparkSession, table_identifier: str, *, history_window: int = 50
) -> dict[str, Any]:
    """Describe a target's lease from its history (read-only).

    Keys: ``target``, ``exists``, ``held`` (the newest record is an acquire,
    renew or data commit, expired or not), ``epoch``, ``op``, ``run_id``,
    ``system_name``, ``feeds``, ``host``, ``pid``, ``acquired_at``, ``version``,
    ``age_seconds`` (since that commit, by the driver's clock),
    ``duration_seconds`` and ``expires_in_seconds`` (duration minus age; negative
    once expired, skew allowance not included).
    """

    status: dict[str, Any] = {"target": table_identifier, "exists": False, "held": False}
    if not check_lease_supported(spark, table_identifier):
        return status
    state = read_lease_state(spark, table_identifier, history_window)
    record = state.record
    status.update(exists=True, epoch=state.epoch)
    if record is None:
        return status
    age = round(_now_utc() - record.committed_at, 1) if record.committed_at > 0 else None
    status.update(
        held=not state.is_free,
        op=record.op,
        run_id=record.run_id,
        system_name=record.system_name,
        feeds=list(record.feeds),
        host=record.host,
        pid=record.pid,
        acquired_at=record.acquired_at,
        version=record.version,
        age_seconds=age,
        duration_seconds=record.duration_s,
        expires_in_seconds=(
            round(record.duration_s - age, 1)
            if record.duration_s is not None and age is not None
            else None
        ),
    )
    return status


__all__ = [
    "APPEND_ONLY_PROPERTY",
    "HEARTBEAT_APP_ID",
    "LEASE_APP_ID",
    "MAX_HEARTBEAT_FAILURES",
    "RECORD_PREFIX",
    "RETENTION_PROPERTY",
    "SEQ_BITS",
    "FencedWrite",
    "LeaseHeartbeat",
    "LeaseRecord",
    "LeaseState",
    "RunLeases",
    "TargetLease",
    "break_target_lease",
    "check_lease_supported",
    "child_session",
    "commit_empty",
    "find_tagged_commit",
    "is_commit_conflict",
    "is_concurrent_transaction",
    "is_create_race",
    "lease_status",
    "lease_token",
    "mirror_user_metadata",
    "read_lease_state",
    "table_lease_key",
    "token_epoch",
]
