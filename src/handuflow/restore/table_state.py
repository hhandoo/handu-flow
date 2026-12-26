"""The state of a Delta table at one version, how to compare it and how to get back to it."""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import asdict, dataclass
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ..data_flow_manager.driver_commit import DriverCommitUnavailable, table_id_in_log
from ..data_flow_manager.housekeeping import quiet_seconds, versions_with_same_rows
from ..data_flow_manager.lease import (
    USER_METADATA_CONF,
    TargetLease,
    child_session,
    error_text,
    find_tagged_commit,
    is_commit_conflict,
    mirror_user_metadata,
    strict_session,
)
from ..platform.exceptions import DataFlowError

_OWN_PROPERTY = "handuflow."
_READ_ATTEMPTS = 5
_RESTORE_ATTEMPTS = 10
# RESTORE fails when any commit lands while it runs.
_CONCURRENT_WRITE = ("ConcurrentWriteException", "DELTA_CONCURRENT_WRITE")
# Commits read beyond the ones between two versions, to follow a RESTORE further back.
_EXTRA_HISTORY = 100


class TableChangedError(RuntimeError):
    """The table kept changing while its state was read, or is not as it was restored."""


@dataclass(frozen=True, slots=True)
class TableState:
    """What identifies the content of a table at ``version``.

    ``committed_at`` (microseconds) and ``commit`` (a digest of what the history says about the
    commit) tell the version from the one of the same number in a table that was dropped and
    created again. ``properties`` are handu-flow's own, with the
    progress of the load.
    """

    version: int
    committed_at: int
    commit: str
    table_id: str
    schema: str
    partition_columns: list[str]
    files: int
    bytes: int
    properties: dict[str, str]

    def to_json(self) -> str:
        return json.dumps(asdict(self), sort_keys=True)

    @classmethod
    def from_json(cls, text: str) -> TableState:
        return cls(**json.loads(text))

    def differences(self, other: TableState, *, files: bool = False) -> list[str]:
        """The parts in which the two states differ.

        ``files`` compares the number of files and bytes too. A lease commit on an append-only
        table adds an empty file, so they can differ although the rows are the same.
        """

        names = ["table_id", "schema", "partition_columns", "properties"]
        names += ["files", "bytes"] if files else []
        return [name for name in names if getattr(self, name) != getattr(other, name)]


def reason_of(error: BaseException) -> str:
    """One line that says what went wrong; for a Java error its innermost cause."""

    lines = [line.strip() for line in str(error).splitlines() if line.strip()]
    causes = [line.removeprefix("Caused by: ") for line in lines if line.startswith("Caused by: ")]
    if causes:
        return causes[-1][:300]
    if len(lines) > 1 and lines[0].startswith("An error occurred while calling"):
        return lines[1].lstrip(": ")[:300]
    return f"{type(error).__name__}: {lines[0][:300] if lines else ''}"


def _history(spark: SparkSession, target: str, depth: int) -> dict[int, Any]:
    rows = (
        DeltaTable.forName(spark, target)
        .history(depth)
        .select(
            "version",
            F.unix_micros(F.col("timestamp").cast("timestamp_ltz")).alias("committed_at"),
            "operation",
            "userMetadata",
            "operationParameters",
            "operationMetrics",
        )
        .collect()
    )
    return {int(row["version"]): row for row in rows}


def _digest(commit: Any) -> str:
    """A digest of a commit that stays the same when its time is told in another way.

    A RESTORE to a version from before in-commit timestamps were enabled makes Delta tell the
    time of every version by the modification time of its log file again.
    """

    parts = [
        commit["operation"],
        commit["userMetadata"],
        dict(commit["operationParameters"] or {}),
        dict(commit["operationMetrics"] or {}),
    ]
    return hashlib.sha256(json.dumps(parts, sort_keys=True).encode()).hexdigest()


def newest_version(spark: SparkSession, target: str) -> int:
    return next(iter(_history(spark, target, 1)))


def table_id(spark: SparkSession, target: str) -> str | None:
    detail = DeltaTable.forName(spark, target).detail().first()
    return str(detail["id"]) if detail is not None else None


def read_state(spark: SparkSession, target: str) -> TableState:
    """The state of the table now.

    A commit that changes no row, such as a renewal of the run's own lease, may land
    meanwhile. TableChangedError when the table goes on changing.
    """

    table = DeltaTable.forName(spark, target)
    for _attempt in range(_READ_ATTEMPTS):
        version, commit = next(iter(_history(spark, target, 1).items()))
        detail = table.detail().first()
        schema = spark.table(target).schema.json()
        after = next(iter(_history(spark, target, 1)))
        if detail is None:
            continue
        if after != version and quiet_seconds(table, version, after) is None:
            continue
        return TableState(
            version=version,
            committed_at=int(commit["committed_at"]),
            commit=_digest(commit),
            table_id=str(detail["id"]),
            schema=schema,
            partition_columns=list(detail["partitionColumns"] or []),
            files=int(detail["numFiles"] or 0),
            bytes=int(detail["sizeInBytes"] or 0),
            properties={
                key: value
                for key, value in sorted((detail["properties"] or {}).items())
                if key.startswith(_OWN_PROPERTY)
            },
        )
    raise TableChangedError(f"{target} is being changed by something else")


def is_in_state(spark: SparkSession, target: str, wanted: TableState) -> bool:
    """Whether the table is proven to be in ``wanted`` already. False when it is not certain."""

    now = read_state(spark, target)
    if now.differences(wanted):
        return False
    commits = _history(spark, target, abs(now.version - wanted.version) + 1 + _EXTRA_HISTORY)
    return bool(
        versions_with_same_rows(commits, now.version)
        & versions_with_same_rows(commits, wanted.version)
    )


def restore_problem(spark: SparkSession, target: str, wanted: TableState) -> str | None:
    """Why the table cannot be put back to ``wanted``; None when it can. Changes nothing."""

    newest = next(iter(_history(spark, target, 1)))
    if newest < wanted.version:
        return (
            f"its newest version is {newest}, before the recorded {wanted.version}: the table "
            "was dropped and created again"
        )
    commit = _history(spark, target, newest - wanted.version + 1).get(wanted.version)
    if commit is None:
        return f"version {wanted.version} is no longer in its Delta log (log retention)"
    # Two maintenance commits can look the same, so the id is compared as well. It is that of the
    # version, not of the table now: a RESTORE also takes back a CREATE OR REPLACE. When the id
    # cannot be told, restore_table still compares it, and what it did is rolled back.
    try:
        created_again = table_id_in_log(spark, target, wanted.version) != wanted.table_id
    except DriverCommitUnavailable:
        created_again = False
    if created_again or (
        int(commit["committed_at"]) != wanted.committed_at and _digest(commit) != wanted.commit
    ):
        return (
            f"version {wanted.version} is another commit than the recorded one: the table was "
            "dropped and created again"
        )
    try:
        # Reads the footer of every file (and its deletion vector), so a missing one shows.
        frame = (
            strict_session(spark)
            .read.format("delta")
            .option("versionAsOf", wanted.version)
            .table(target)
        )
        frame.select(F.input_file_name().alias("file")).distinct().count()
    except Exception as error:  # noqa: BLE001 - reported as the reason, whatever it is
        return (
            f"version {wanted.version} cannot be read; its files were probably removed by "
            f"VACUUM: {reason_of(error)}"
        )
    return None


def restore_table(
    lease: TargetLease, target: str, wanted: TableState, execution_id: str
) -> TableState:
    """Put the table back to ``wanted`` in one commit; return its state after it.

    Delta attaches no transaction id to a RESTORE, but refuses it when any commit lands while
    it runs, such as another run taking the lease over. The lease is checked right before each
    attempt and again after the commit, and is not renewed during the statement.
    """

    spark = lease.spark
    before = next(iter(_history(spark, target, 1)))
    metadata = mirror_user_metadata(execution_id, lease.epoch)
    for attempt in range(1, _RESTORE_ATTEMPTS + 1):
        lease.check_unfenced_step("restore")
        child = child_session(spark, {USER_METADATA_CONF: metadata})
        try:
            with lease.renewals_paused("restore"):
                child.sql(  # pyright: ignore[reportUnknownMemberType]
                    f"RESTORE TABLE {target} TO VERSION AS OF {int(wanted.version)}"
                ).collect()
            break
        except Exception as error:
            text = error_text(error)
            conflict = is_commit_conflict(error) or any(mark in text for mark in _CONCURRENT_WRITE)
            # A connection can fail after the commit landed.
            if find_tagged_commit(spark, target, before, metadata) is not None:
                break
            if not conflict or attempt == _RESTORE_ATTEMPTS:
                raise
        time.sleep(min(0.2 * attempt, 1.0))
    try:
        lease.check_unfenced_step("restore", data_committed=True)
    except DataFlowError as error:
        raise TableChangedError(
            f"{target} was put back, but its lease was lost meanwhile: another run or restore "
            f"may have written it before or after ({error.context.get('reason')})"
        ) from error
    now = read_state(spark, target)
    committed = find_tagged_commit(spark, target, before, metadata)
    different = now.differences(wanted, files=now.version == committed)
    if different or not is_in_state(spark, target, wanted):
        raise TableChangedError(
            f"{target} is not in the state of version {wanted.version} after the restore"
            + (f": different {', '.join(different)}" if different else "")
        )
    return now
