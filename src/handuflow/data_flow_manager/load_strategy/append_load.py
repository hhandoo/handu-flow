"""Append load strategy: the target holds every row ever added to the source."""

from __future__ import annotations

import uuid
from typing import Any

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DataType, MapType, StructType, VariantType

from ...platform.exceptions import DataFlowError, LoadErrors
from ..lease import is_rewrite_commit
from .base import MODE_INCREMENTAL, MODE_SNAPSHOT_COMPARISON, SOURCE_VERSION_COLUMN, col, row_hash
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

# Working columns of the snapshot comparison; __x_ names never collide with a business
# column (RESERVED_COLUMN).
_ROW_KEY = "__x_hf_row_key"
_OCCURRENCE = "__x_hf_occurrence"
_L_ROW_KEY = "__x_hf_l_row_key"
_L_OCCURRENCE = "__x_hf_l_occurrence"
_L_COLUMN = "__x_hf_l_"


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

    def _rewrite_commits(self) -> list[int]:
        """Commits of the range in which handu-flow only changed the source's partitioning."""

        return [int(r["version"]) for r in self._history if is_rewrite_commit(r["userMetadata"])]

    def _check_segments(self, boundaries: list[int]) -> None:
        """CHANGE_FEED_UNAVAILABLE at an unmarked commit that changed only the source's layout.

        Delta refuses to read a change feed across a new partitioning, and the feed
        shows that commit as an insert of every row. handu-flow's own commits are known
        to change no row (``_rewrite_commits``); for any other commit that kept the
        columns the rows cannot be told from new ones, so nothing is appended.
        """

        source = self.load_manifest.source_address.table_identifier
        own = self._rewrite_commits()

        def columns(version: int) -> list[tuple[str, str]]:
            reader = self.spark_session.read.format("delta").option("versionAsOf", version)
            fields = reader.table(source).schema.fields
            return [(field.name, field.dataType.simpleString()) for field in fields]

        for version in boundaries:
            if version not in own and columns(version - 1) == columns(version):
                raise DataFlowError(
                    LoadErrors.CHANGE_FEED_UNAVAILABLE,
                    feed=self.feed_id,
                    source=source,
                    versions=str(version),
                    reason="this commit kept the source's columns but changed its layout "
                    "(such as the partitioning), so its change feed can show every row as new",
                )

    def _change_feed_change_set(
        self, changes: DataFrame, probe: list[Any], context: LoadContext
    ) -> ChangeSet:
        """The inserted rows of the change feed, each with its commit version."""

        rewrites = self._rewrite_commits()
        if rewrites:
            self.configuration_context.logging.logger.info(
                "Feed %s: source commits %s only changed the partitioning; their rows are not new.",
                self.feed_id,
                rewrites,
            )
            changes = changes.where(~F.col(COMMIT_VERSION).isin(rewrites))
            probe = [row for row in probe if int(row[COMMIT_VERSION]) not in rewrites]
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
        """Rows present at V and not at L (EXCEPT ALL on the business columns).

        The multiset difference keeps EXCEPT ALL's row equality, but is worked out with
        an occurrence number per group of equal rows and an anti join, so the rows
        appended are the snapshot's own rows. A plain ``EXCEPT ALL`` returns its
        grouping values, which turns -0.0 into 0.0 (and normalizes NaN), and it cannot
        compare MAP or VARIANT columns at all. Columns of those types (also nested) are
        compared by the documented row hash of just those columns (JSON, see "Metadata
        columns"); every other column is compared by value, as EXCEPT ALL does.
        """

        rows_read = snapshot.count() + old.count()
        columns = list(snapshot.columns)
        types = {field_.name: field_.dataType for field_ in snapshot.schema.fields}
        by_value = [name for name in columns if not _needs_hash(types[name])]
        by_hash = [name for name in columns if _needs_hash(types[name])]
        row_key = row_hash(by_hash, snapshot.schema) if by_hash else F.lit("")
        occurrence = Window.partitionBy(*[col(name) for name in by_value], col(_ROW_KEY)).orderBy(
            col(_ROW_KEY)
        )

        def numbered(frame: DataFrame) -> DataFrame:
            return frame.withColumn(_ROW_KEY, row_key).withColumn(
                _OCCURRENCE, F.row_number().over(occurrence)
            )

        # The snapshot at L, with its compared columns under positional working names
        # (so the join condition never needs a qualified name).
        at_l = numbered(old.select(*aligned_columns(old, snapshot.schema))).select(
            col(_ROW_KEY).alias(_L_ROW_KEY),
            col(_OCCURRENCE).alias(_L_OCCURRENCE),
            *[col(name).alias(f"{_L_COLUMN}{index}") for index, name in enumerate(by_value)],
        )
        condition = (col(_ROW_KEY) == col(_L_ROW_KEY)) & (col(_OCCURRENCE) == col(_L_OCCURRENCE))
        for index, name in enumerate(by_value):
            condition = condition & col(name).eqNullSafe(col(f"{_L_COLUMN}{index}"))
        added = (
            numbered(snapshot).join(at_l, on=condition, how="left_anti").drop(_ROW_KEY, _OCCURRENCE)
        )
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


def _needs_hash(data_type: DataType) -> bool:
    """Whether Spark cannot compare a column of this type (MAP or VARIANT, also nested)."""

    if isinstance(data_type, MapType | VariantType):
        return True
    if isinstance(data_type, ArrayType):
        return _needs_hash(data_type.elementType)
    if isinstance(data_type, StructType):
        return any(_needs_hash(field_.dataType) for field_ in data_type.fields)
    return False
