"""Append load strategy: the target holds every row ever added to the source."""

from __future__ import annotations

import uuid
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
        """Append the staged rows in one commit; new source columns are added to the target.

        The append is an idempotent Delta write: ``txnAppId`` names the target
        (``handuflow:APPEND_LOAD:<target table id>``) and ``txnVersion`` is the pinned
        source version ``V``. Delta checks it inside the commit, so of two overlapping
        runs that passed the ``__x_source_version`` check for the same ``V``, only the
        first appends; the second writes nothing. Delta keeps transaction ids across a
        ``RESTORE`` of the target, so a skipped write is checked against the data: if
        the rows of this range are not in the target (a restore removed them), the
        rows are appended under a transaction id of their own.

        The counts are those of this load's own commit, found by its ``userMetadata``.

        Under the run's lease (C30) the transaction id is the lease token instead
        (Delta takes one per write): a stale holder's append is skipped or fails,
        HF-LOAD-024. A rerun's range is still recognised by ``_start_version``; the
        restore fallback is not needed, since every lease token is new.
        """

        target = self.load_manifest.target_address
        if not staged.limit(1).count():
            # Nothing to append (for example a range of updates only): no commit at all.
            return TargetCounts()
        if self._fence.lease is not None:
            version = self._fence.commit(
                "append",
                lambda write: (
                    staged.write.format("delta")
                    .mode("append")
                    .option("mergeSchema", "true")
                    .options(**write.options)
                    .saveAsTable(target.table_identifier)
                ),
            )
            metrics = (self._commit_metrics(target, version) if version is not None else None) or {}
            return TargetCounts(inserted=int(metrics.get("numOutputRows", 0)))
        app_id = f"handuflow:{self.LOAD_TYPE}:{context.target_table_id or target.table_identifier}"
        counts = self._append(staged, context, app_id)
        if counts is not None:
            return counts
        if not self._range_in_target(context):
            before = self._read_delta_version(target)
            self.configuration_context.logging.logger.warning(
                "Feed %s: Delta skipped the append for source version %d as already done, "
                "but the target does not hold those rows (it was restored); appending them.",
                self.feed_id,
                context.source_version,
            )
            counts = self._append(staged, context, f"{app_id}@{before}")
            if counts is not None:
                return counts
        self.configuration_context.logging.logger.warning(
            "Feed %s: another attempt already appended source versions up to %d to %s; "
            "nothing is appended.",
            self.feed_id,
            context.source_version,
            target.table_identifier,
        )
        return TargetCounts()

    def _append(self, staged: DataFrame, context: LoadContext, app_id: str) -> TargetCounts | None:
        """One idempotent append; its counts, or None when Delta skipped it."""

        target = self.load_manifest.target_address
        before = self._read_delta_version(target)
        tag = f"handuflow:{self.configuration_context.run_id}:{uuid.uuid4()}"
        (
            staged.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .option("txnAppId", app_id)
            .option("txnVersion", context.source_version)
            .option("userMetadata", tag)
            .saveAsTable(target.table_identifier)
        )
        commit = self._tagged_commit(target, before, tag)
        if commit is None:
            return None
        return TargetCounts(inserted=int(commit[1].get("numOutputRows", 0)))

    def _range_in_target(self, context: LoadContext) -> bool:
        """Whether the target holds rows appended for this load's range (start, V]."""

        start = context.start_version if context.start_version is not None else -1
        table = self.spark_session.table(self.load_manifest.target_address.table_identifier)
        if SOURCE_VERSION_COLUMN not in table.columns:
            return False
        return bool(
            table.where(
                (F.col(SOURCE_VERSION_COLUMN) > start)
                & (F.col(SOURCE_VERSION_COLUMN) <= context.source_version)
            )
            .limit(1)
            .count()
        )
