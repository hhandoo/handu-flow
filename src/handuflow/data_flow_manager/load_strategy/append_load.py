"""Append load strategy: the target holds every row ever added to the source."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ...platform.exceptions import DataFlowError, LoadErrors
from .base import MODE_INCREMENTAL, MODE_SNAPSHOT_COMPARISON, SOURCE_VERSION_COLUMN
from .incremental import (
    CHANGE_TYPE,
    COMMIT_VERSION,
    INSERT,
    ChangeSet,
    IncrementalLoadStrategy,
    LoadContext,
    TargetCounts,
    aligned_columns,
)


class AppendLoadStrategy(IncrementalLoadStrategy):
    """Append the rows inserted into the source since the last load.

    Updates and deletes in the source are ignored by design. The append is
    idempotent: rows already appended by an earlier attempt are recognised by
    their ``__x_source_version`` (see ``_start_version``).
    """

    LOAD_TYPE = "APPEND_LOAD"
    KEYED = False

    def _start_version(self, context: LoadContext) -> int | None:
        """The version after which inserts are appended; None when nothing is left to append.

        Target rows with ``__x_source_version`` above ``L`` were appended by an
        earlier attempt that stopped before it recorded ``handuflow.sourceVersion``.
        That attempt appended every insert up to the highest such version ``M``,
        so this load continues after ``M``: with an unchanged source (``M``
        reaches ``V``) nothing is appended and only the version is recorded; if
        the source moved on, only the later inserts are appended. The check reads
        the data itself, so it stays correct after a RESTORE of the target.
        """

        if context.last_version is None:  # an incremental load always has one
            raise RuntimeError("APPEND_LOAD incremental step without a last loaded version")
        target = self.load_manifest.target_address.table_identifier
        if SOURCE_VERSION_COLUMN not in self.spark_session.table(target).columns:
            return context.last_version
        row = (
            self.spark_session.table(target)
            .where(F.col(SOURCE_VERSION_COLUMN) > context.last_version)
            .agg(F.max(SOURCE_VERSION_COLUMN).alias("appended"))
            .first()
        )
        appended = row["appended"] if row is not None else None
        if appended is None:
            return context.last_version

        appended = int(appended)
        if appended > context.source_version:
            raise DataFlowError(
                LoadErrors.SOURCE_VERSION_REGRESSED,
                feed=self.feed_id,
                source=self.load_manifest.source_address.table_identifier,
                source_version=context.source_version,
                appended_version=appended,
                reason="the target holds rows from a newer source version than the source has",
            )
        logger = self.configuration_context.logging.logger
        if appended == context.source_version:
            logger.warning(
                "Feed %s: the target already holds the rows of source versions %d..%d from an "
                "earlier attempt; nothing is appended, only handuflow.sourceVersion is recorded.",
                self.feed_id,
                context.last_version + 1,
                context.source_version,
            )
            return None
        logger.warning(
            "Feed %s: an earlier attempt already appended source versions %d..%d; appending "
            "the changes after version %d.",
            self.feed_id,
            context.last_version + 1,
            appended,
            appended,
        )
        return appended

    def _change_feed_change_set(
        self, changes: DataFrame, probe: list[Any], context: LoadContext
    ) -> ChangeSet:
        """The inserted rows of the change feed, each with its commit version."""

        rows_read = sum(int(row["rows"]) for row in probe)
        not_append_only = sorted(
            {int(row[COMMIT_VERSION]) for row in probe if row[CHANGE_TYPE] != INSERT}
        )
        if not_append_only:
            self.configuration_context.logging.logger.warning(
                "Feed %s: source commits %s update or delete rows, so the source is not "
                "append-only. APPEND_LOAD ignores updates and deletes; rows rewritten by an "
                "overwrite are appended again.",
                self.feed_id,
                not_append_only,
            )
        inserts = changes.where(F.col(CHANGE_TYPE) == INSERT)
        frame = self._stage_frame(inserts, context, F.col(COMMIT_VERSION), F.lit(True))
        return ChangeSet(frame=frame, rows_read=rows_read, mode=MODE_INCREMENTAL)

    def _snapshot_change_set(
        self, snapshot: DataFrame, old: DataFrame, context: LoadContext
    ) -> ChangeSet:
        """Rows present at V and not at L (EXCEPT ALL on the business columns)."""

        rows_read = snapshot.count() + old.count()
        added = snapshot.exceptAll(old.select(*aligned_columns(old, snapshot.schema)))
        frame = self._stage_frame(added, context, F.lit(context.source_version), F.lit(True))
        return ChangeSet(frame=frame, rows_read=rows_read, mode=MODE_SNAPSHOT_COMPARISON)

    def _initial_target_frame(self, staged: DataFrame, context: LoadContext) -> DataFrame:
        return staged

    def _load_target(self, staged: DataFrame, context: LoadContext) -> TargetCounts:
        """Append the staged rows in one commit; new source columns are added to the target."""

        (
            staged.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(self.load_manifest.target_address.table_identifier)
        )
        _, metrics = self._last_commit(self.load_manifest.target_address)
        return TargetCounts(inserted=int(metrics.get("numOutputRows", 0)))
