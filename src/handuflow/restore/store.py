"""The two metadata tables of the staging schema: restore points and the restore history.

A restore point is one row, so it exists completely or not at all. The history is a log that
only grows: its newest event that is not a mere record says whether runs are on hold. Only the
holder of the lease on the history table writes to it, so its events have one order.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F

from ..data_flow_manager.lease import (
    TargetLease,
    find_tagged_commit,
    is_create_race,
    strict_session,
)
from ..data_flow_manager.run_snapshot import TableKind, observe_table
from ..platform.configurator.dataclasses.context import ConfigurationContext
from ..platform.exceptions import HanduflowError, RestoreError, RestoreErrors
from .models import RECORD_ONLY, RestoredTable, RestoreEvent, RestorePoint, RestorePointFeed
from .table_state import TableState, reason_of

METADATA_VERSION = 1
POINTS_TABLE = "t_system_restore"
HISTORY_TABLE = "t_system_restore_history"
_POINTS_SCHEMA = (
    "restore_point_id STRING, system_name STRING, environment STRING, "
    "created_at TIMESTAMP_LTZ, run_id STRING, "
    "failed_checks INT, "
    "feeds ARRAY<STRUCT<feed_id: STRING, load_type: STRING, target: STRING, version: BIGINT, "
    "state: STRING>>, handuflow_version STRING, metadata_version INT"
)
_HISTORY_SCHEMA = (
    "system_name STRING, environment STRING, sequence BIGINT, event_time TIMESTAMP_LTZ, "
    "event STRING, execution_id STRING, restore_point_id STRING, runs_held BOOLEAN, "
    "held_before BOOLEAN, initiated_by STRING, message STRING, "
    "tables ARRAY<STRUCT<feed_id: STRING, target: STRING, status: STRING, state: STRING, "
    "previous: STRING, error: STRING>>, handuflow_version STRING, metadata_version INT"
)


@contextmanager
def _using(table: str) -> Iterator[None]:
    try:
        yield
    except HanduflowError:
        raise
    except Exception as error:
        raise RestoreError(
            RestoreErrors.METADATA_UNUSABLE, cause=error, table=table, reason=reason_of(error)
        ) from error


class RestoreStore:
    """Reads and writes the restore metadata of one system in one environment.

    The same project for another environment often has the same system name, and may use the
    same staging schema. A failure is a RestoreError ``METADATA_UNUSABLE``.
    """

    def __init__(self, context: ConfigurationContext) -> None:
        self._spark: SparkSession = context.spark_config.spark
        self._system = context.default.system_name
        self._environment = context.default.environment
        self._namespace = context.staging_layer.staging_layer_namespace
        self.points_table = f"{self._namespace}.`{POINTS_TABLE}`"
        self.history_table = f"{self._namespace}.`{HISTORY_TABLE}`"

    # -------------------------------------------------------------- tables

    def create_history(self) -> None:
        with _using(self.history_table):
            self._create(self.history_table, _HISTORY_SCHEMA)

    def _create(self, table: str, schema: str) -> None:
        if self._exists(table):
            return
        self._spark.sql(  # pyright: ignore[reportUnknownMemberType]
            f"CREATE SCHEMA IF NOT EXISTS {self._namespace}"
        )
        try:
            # Each write adds one small file; Delta joins them from time to time.
            self._spark.sql(  # pyright: ignore[reportUnknownMemberType]
                f"CREATE TABLE IF NOT EXISTS {table} ({schema}) USING delta "
                "TBLPROPERTIES ('delta.autoOptimize.autoCompact' = 'true')"
            )
        except Exception as error:
            # Another run made it at the same moment.
            if not is_create_race(error) or not self._exists(table):
                raise

    def _exists(self, table: str) -> bool:
        kind = observe_table(self._spark, table).kind
        if kind not in (TableKind.DELTA, TableKind.MISSING):
            raise RestoreError(
                RestoreErrors.METADATA_UNUSABLE,
                table=table,
                reason=f"it is not a Delta table ({kind})",
            )
        return kind is TableKind.DELTA

    def _rows(self, table: str) -> DataFrame | None:
        if not self._exists(table):
            return None
        # A missing file must fail: a hold that is silently not seen lets runs load.
        return (
            strict_session(self._spark)
            .table(table)
            .where(
                (F.col("system_name") == self._system) & (F.col("environment") == self._environment)
            )
        )

    # -------------------------------------------------------------- restore points

    def add_point(self, point: RestorePoint, handuflow_version: str) -> None:
        with _using(self.points_table):
            self._create(self.points_table, _POINTS_SCHEMA)
            feeds = [
                (feed.feed_id, feed.load_type, feed.target, feed.version, feed.state.to_json())
                for feed in point.feeds
            ]
            row = (
                point.restore_point_id,
                self._system,
                self._environment,
                point.created_at,
                point.run_id,
                point.failed_checks,
                feeds,
                handuflow_version,
                METADATA_VERSION,
            )
            frame = self._spark.createDataFrame([row], _POINTS_SCHEMA)
            # With a transaction id of its own: one the caller set for the session would make Delta
            # skip the write.
            tag = f"handuflow:restore-point:{point.restore_point_id}"
            latest = DeltaTable.forName(self._spark, self.points_table).history(1).first()
            (
                frame.write.format("delta")
                .mode("append")
                .option("txnAppId", tag)
                .option("txnVersion", 1)
                .option("userMetadata", tag)
                .saveAsTable(self.points_table)
            )
            before = int(latest["version"]) if latest is not None else -1
            if find_tagged_commit(self._spark, self.points_table, before, tag) is None:
                raise RuntimeError("Delta did not store the restore point")

    def points(self, restore_point_id: str | None = None) -> list[RestorePoint]:
        """The restore points of the system, newest first (only the one asked for)."""

        with _using(self.points_table):
            rows = self._rows(self.points_table)
            if rows is None:
                return []
            if restore_point_id is not None:
                rows = rows.where(F.col("restore_point_id") == restore_point_id)
            found = rows.withColumn("_micros", F.unix_micros("created_at")).collect()
            return [
                RestorePoint(
                    restore_point_id=row["restore_point_id"],
                    created_at=_moment(row["_micros"]),
                    run_id=row["run_id"],
                    failed_checks=int(row["failed_checks"]),
                    feeds=tuple(
                        RestorePointFeed(
                            feed_id=feed["feed_id"],
                            load_type=feed["load_type"],
                            target=feed["target"],
                            state=TableState.from_json(feed["state"]),
                        )
                        for feed in row["feeds"]
                    ),
                )
                for row in sorted(found, key=lambda row: int(row["_micros"]), reverse=True)
            ]

    # -------------------------------------------------------------- history

    def events(self) -> list[RestoreEvent]:
        """Every event of the system, oldest first."""

        with _using(self.history_table):
            rows = self._rows(self.history_table)
            return [] if rows is None else self._events(rows)

    def state(self) -> RestoreEvent | None:
        """The newest event that decides what may happen now; None without any."""

        with _using(self.history_table):
            rows = self._rows(self.history_table)
            if rows is None:
                return None
            deciding = rows.where(~F.col("event").isin(sorted(RECORD_ONLY)))
            found = self._events(deciding.orderBy(F.col("sequence").desc()).limit(1))
            return found[0] if found else None

    def add_event(
        self, lease: TargetLease, event: RestoreEvent, handuflow_version: str
    ) -> RestoreEvent:
        """Append ``event`` with the next sequence, fenced by the lease on the history table."""

        with _using(self.history_table):
            rows = self._rows(self.history_table)
            newest = rows.agg(F.max("sequence")).first() if rows is not None else None
            sequence = int(newest[0]) + 1 if newest is not None and newest[0] is not None else 1
            tables = [
                (
                    table.feed_id,
                    table.target,
                    table.status,
                    table.state.to_json() if table.state else None,
                    table.previous.to_json() if table.previous else None,
                    table.error,
                )
                for table in event.tables
            ]
            row = (
                self._system,
                self._environment,
                sequence,
                event.event_time,
                event.event,
                event.execution_id,
                event.restore_point_id,
                event.runs_held,
                event.held_before,
                event.initiated_by,
                event.message,
                tables,
                handuflow_version,
                METADATA_VERSION,
            )
            frame = self._spark.createDataFrame([row], _HISTORY_SCHEMA)
            with lease.fenced("restore history") as write:
                (
                    frame.write.format("delta")
                    .mode("append")
                    .options(**write.options)
                    .saveAsTable(self.history_table)
                )
            return event

    def _events(self, rows: DataFrame) -> list[RestoreEvent]:
        found = rows.withColumn("_micros", F.unix_micros("event_time")).collect()
        return [
            RestoreEvent(
                sequence=int(row["sequence"]),
                event_time=_moment(row["_micros"]),
                event=row["event"],
                execution_id=row["execution_id"],
                restore_point_id=row["restore_point_id"],
                runs_held=bool(row["runs_held"]),
                held_before=bool(row["held_before"]),
                initiated_by=row["initiated_by"],
                message=row["message"],
                tables=_tables(row["tables"]),
            )
            for row in sorted(found, key=lambda row: int(row["sequence"]))
        ]


def _tables(rows: Sequence[Row] | None) -> tuple[RestoredTable, ...]:
    def state(text: Any) -> TableState | None:
        return TableState.from_json(text) if text else None

    return tuple(
        RestoredTable(
            feed_id=row["feed_id"],
            target=row["target"],
            status=row["status"],
            state=state(row["state"]),
            previous=state(row["previous"]),
            error=row["error"],
        )
        for row in rows or ()
    )


def _moment(micros: int) -> datetime:
    return datetime.fromtimestamp(micros / 1e6, UTC)
