"""Append load strategy: the target holds every row ever added to the source."""

from __future__ import annotations

import uuid
from typing import Any

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DataType, MapType, StructType, VariantType

from ...platform.exceptions import DataFlowError, LoadErrors
from ..lease import is_rewrite_commit
from ..plan_inspection import partition_columns
from .base import MODE_INCREMENTAL, MODE_SNAPSHOT_COMPARISON, SOURCE_VERSION_COLUMN, col, row_hash
from .feed_values import feed_image
from .incremental import (
    ALTERED,
    ALTERED_KEY,
    CHANGE_TYPE,
    COMMIT_VERSION,
    INSERT,
    UPDATE_POSTIMAGE,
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
# Working columns of the exact values of altered inserts.
_FILE_PATH = "__x_hf_file_path"
_IMAGE = "__x_hf_image"
_EXACT = "__x_hf_exact"
_UPDATED = "__x_hf_updated"
_SINGLE = "__x_hf_single"
_CERTAIN = "__x_hf_certain"
_WANTED = "__x_hf_wanted"
_FOUND = "__x_hf_found"
_VALUES = "__x_hf_values"
_POSITION = "__x_hf_position"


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

    def _partitioning(self, version: int) -> list[str] | None:
        """The source's partition columns at ``version``; None when they cannot be told."""

        try:
            return partition_columns(self._read_source_table(version))
        except DataFlowError:  # the version is no longer readable
            return None

    def _check_layout(self) -> None:
        """CHANGE_FEED_UNAVAILABLE at an unmarked commit that repartitioned the source.

        The feed shows such a commit as a delete and an insert of every row, so every row
        would be appended again. Only an overwrite, a replaced or a cloned table can change the
        partitioning, so only those commits are looked at. handu-flow's own
        commits are marked and skipped.
        """

        own = self._rewrite_commits()
        for row in self._history:
            version, operation = int(row["version"]), str(row["operation"] or "").upper()
            mode = str((row["operationParameters"] or {}).get("mode") or "").upper()
            changes_layout = mode == "OVERWRITE" or "REPLACE" in operation or "CLONE" in operation
            if version in own or not changes_layout:
                continue
            before, after = self._partitioning(version - 1), self._partitioning(version)
            if before is None or after is None or before != after:
                raise DataFlowError(
                    LoadErrors.CHANGE_FEED_UNAVAILABLE,
                    feed=self.feed_id,
                    source=self.load_manifest.source_address.table_identifier,
                    versions=str(version),
                    partition_columns_before=before,
                    partition_columns_after=after,
                    reason="this commit overwrote the source with another partitioning (or its "
                    "partitioning could not be read), so its change feed can show every row "
                    "as new",
                )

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
        altered = {
            int(row[COMMIT_VERSION]): (int(row["rows"]), int(row["altered"]))
            for row in probe
            if row[CHANGE_TYPE] == INSERT and row["altered"]
        }
        if altered:
            exact = self._exact_inserts(changes, altered, set(not_append_only))
            columns = [*[col(name) for name in context.business_columns], col(COMMIT_VERSION)]
            inserts = inserts.where(~F.col(ALTERED)).select(*columns)
            inserts = inserts.unionByName(exact.select(*columns))
        frame = self._stage_frame(inserts, context, F.col(COMMIT_VERSION), F.lit(True))
        return ChangeSet(frame=frame, rows_read=rows_read, mode=MODE_INCREMENTAL)

    def _snapshot_change_set(
        self, snapshot: DataFrame, old: DataFrame | None, context: LoadContext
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

        if old is None:
            raise RuntimeError("APPEND_LOAD compares two source snapshots")
        rows_read = snapshot.count() + old.count()
        added = self._multiset_difference(snapshot, old, list(snapshot.columns))
        frame = self._stage_frame(added, context, F.lit(context.source_version), F.lit(True))
        return ChangeSet(frame=frame, rows_read=rows_read, mode=MODE_SNAPSHOT_COMPARISON)

    def _multiset_difference(
        self, snapshot: DataFrame, old: DataFrame, columns: list[str]
    ) -> DataFrame:
        """``snapshot`` EXCEPT ALL ``old`` on ``columns``, as rows of ``snapshot``."""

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
        compared = StructType([field_ for field_ in snapshot.schema if field_.name in columns])
        at_l = numbered(old.select(*aligned_columns(old, compared))).select(
            col(_ROW_KEY).alias(_L_ROW_KEY),
            col(_OCCURRENCE).alias(_L_OCCURRENCE),
            *[col(name).alias(f"{_L_COLUMN}{index}") for index, name in enumerate(by_value)],
        )
        condition = (col(_ROW_KEY) == col(_L_ROW_KEY)) & (col(_OCCURRENCE) == col(_L_OCCURRENCE))
        for index, name in enumerate(by_value):
            condition = condition & col(name).eqNullSafe(col(f"{_L_COLUMN}{index}"))
        return (
            numbered(snapshot).join(at_l, on=condition, how="left_anti").drop(_ROW_KEY, _OCCURRENCE)
        )

    # ------------------------------------------- exact values of altered inserts

    def _exact_inserts(
        self,
        changes: DataFrame,
        altered: dict[int, tuple[int, int]],
        mixed: set[int],
    ) -> DataFrame:
        """The inserted rows the feed may have altered, with the values the table holds.

        ``altered`` maps a commit to its number of inserted rows and of altered ones;
        ``mixed`` are the commits that also update or delete rows. The rows of a commit
        that only inserts are those of the data files it added. In a mixed commit those
        files also hold updated and copied rows, which are told apart by comparison with
        the files it removed and with the feed. When a row cannot be told for certain the
        load fails with CHANGE_FEED_UNAVAILABLE: nothing is guessed.
        """

        versions = sorted(altered)
        self.configuration_context.logging.logger.info(
            "Feed %s: the change feed may have altered values of %d inserted rows (text that is "
            "not valid UTF-8, or a date in October 1582); they are read from the source's data "
            "files instead.",
            self.feed_id,
            sum(count for _rows, count in altered.values()),
        )
        try:
            files = {
                version: self._files(version)
                for version in sorted({v for c in versions for v in (c - 1, c)})
            }
            added = {version: files[version] - files[version - 1] for version in versions}
            parts, remaining = self._inserts_of_pure_commits(altered, mixed, files, added)
            for version in remaining:
                removed = files[version - 1] - files[version]
                parts.append(
                    self._inserts_of_commit(
                        changes, version, altered[version], added[version], removed
                    )
                )
            exact = parts[0]
            for part in parts[1:]:
                exact = exact.unionByName(part)
            exact = self._cache(exact)
            found = {
                int(row[COMMIT_VERSION]): int(row["count"])
                for row in exact.groupBy(COMMIT_VERSION).count().collect()
            }
        except DataFlowError:
            raise
        except Exception as error:  # noqa: BLE001 - classified, never swallowed
            raise self._change_data_error(
                error, versions=f"{versions[0]}..{versions[-1]}"
            ) from error
        wrong = [version for version in versions if found.get(version, 0) != altered[version][1]]
        if wrong:
            raise self._not_told_apart(wrong)
        return exact

    def _not_told_apart(self, versions: list[int]) -> DataFlowError:
        return DataFlowError(
            LoadErrors.CHANGE_FEED_UNAVAILABLE,
            feed=self.feed_id,
            source=self.load_manifest.source_address.table_identifier,
            versions=", ".join(str(version) for version in versions),
            reason="the change feed altered values of inserted rows (text that is not valid "
            "UTF-8, or a date in October 1582), and the inserted rows cannot be told from "
            "the updated ones in these commits",
        )

    def _files(self, version: int) -> set[str]:
        return set(self._read_source_table(version).inputFiles())

    def _rows_of_files(self, version: int, commits: dict[str, int]) -> DataFrame:
        """The altered rows of data files at ``version``, each with its file's commit.

        All rows are kept; ``ALTERED`` tells which the feed may alter.
        """

        raw = self._read_source_table(version)
        paths = self.spark_session.createDataFrame(
            list(commits.items()), f"{_FILE_PATH} STRING, {COMMIT_VERSION} BIGINT"
        )
        # inputFiles() gives plain paths, _metadata percent-encoded ones (where a + is a +).
        path = F.url_decode(F.replace(F.col("_metadata.file_path"), F.lit("+"), F.lit("%2B")))
        rows = raw.withColumn(_FILE_PATH, path).join(F.broadcast(paths), on=_FILE_PATH, how="inner")
        rows = rows.withColumn(CHANGE_TYPE, F.lit(INSERT)).drop(_FILE_PATH)
        aligned = self._align_segment(rows, version, self._source_schema_at_v(), self._renames())
        return self._business_changes(aligned).drop(CHANGE_TYPE, ALTERED_KEY)

    def _inserts_of_pure_commits(
        self,
        altered: dict[int, tuple[int, int]],
        mixed: set[int],
        files: dict[int, set[str]],
        added: dict[int, set[str]],
    ) -> tuple[list[DataFrame], list[int]]:
        """The altered rows of the insert-only commits, and the commits left to read alone.

        Commits whose files still exist at a later one are read together at that version.
        A commit whose files do not hold exactly its inserted rows there (some were
        deleted since) is left.
        """

        groups: list[tuple[int, list[int]]] = []
        for version in sorted(set(altered) - mixed, reverse=True):
            if groups and added[version] <= files[groups[-1][0]]:
                groups[-1][1].append(version)
            else:
                groups.append((version, [version]))
        frames: list[DataFrame] = []
        good: set[int] = set()
        for at, versions in groups:
            commits = {path: version for version in versions for path in added[version]}
            if not commits:
                continue
            rows = self._cache(self._rows_of_files(at, commits))
            counts = {
                int(row[COMMIT_VERSION]): (int(row["rows"]), int(row["altered"]))
                for row in rows.groupBy(COMMIT_VERSION)
                .agg(
                    F.count(F.lit(1)).alias("rows"),
                    F.sum(F.when(F.col(ALTERED), 1).otherwise(0)).alias("altered"),
                )
                .collect()
            }
            exact = [version for version in versions if counts.get(version) == altered[version]]
            if exact:
                good.update(exact)
                frames.append(
                    rows.where(F.col(ALTERED) & F.col(COMMIT_VERSION).isin(exact)).drop(ALTERED)
                )
        return frames, [version for version in sorted(altered) if version not in good]

    def _inserts_of_commit(
        self,
        changes: DataFrame,
        version: int,
        counts: tuple[int, int],
        added: set[str],
        removed: set[str],
    ) -> DataFrame:
        """The altered inserted rows of one commit that may also update or delete rows.

        Rows are matched by their image: what the feed returns for them. The inserted rows
        of an image are certain in two cases only. Either every row of that image in the
        files the commit added or removed has the same exact value, so theirs is that one.
        Or the commit updated no row to that image, and the added files hold exactly as many
        rows of it that the removed files did not hold, so those are the inserted ones.
        """

        if not added:
            raise self._not_told_apart([version])
        rows = self._rows_of_files(version, dict.fromkeys(added, version))
        if rows.count() == counts[0]:
            # An inserted row is always in an added file, so these are the inserted rows.
            return rows.where(F.col(ALTERED)).drop(ALTERED)
        new = rows.where(F.col(ALTERED)).drop(ALTERED)
        names = [name for name in new.columns if name != COMMIT_VERSION]
        old = new.limit(0)
        if removed:
            old = self._rows_of_files(version - 1, dict.fromkeys(removed, version))
            old = old.where(F.col(ALTERED)).drop(ALTERED)

        def with_image(frame: DataFrame) -> DataFrame:
            types = {field_.name: field_.dataType for field_ in frame.schema.fields}
            images = {name: f"{_IMAGE}_{index}" for index, name in enumerate(sorted(names))}
            seen = frame.select(
                "*",
                *[
                    feed_image(col(name), types[name]).alias(image)
                    for name, image in images.items()
                ],
            )
            return seen.withColumn(_IMAGE, row_hash(list(images.values()), seen.schema)).drop(
                *images.values()
            )

        def exact(frame: DataFrame) -> DataFrame:
            return with_image(frame).withColumn(_EXACT, row_hash(names, frame.schema))

        def only(change_type: str) -> Column:
            return F.sum(F.when(F.col(CHANGE_TYPE) == change_type, 1).otherwise(0))

        wanted = (
            with_image(changes.where(F.col(ALTERED) & (F.col(COMMIT_VERSION) == version)))
            .groupBy(_IMAGE)
            .agg(only(INSERT).alias(_WANTED), only(UPDATE_POSTIMAGE).alias(_UPDATED))
            .where(F.col(_WANTED) > 0)
        )
        values = (
            exact(new.unionByName(old)).groupBy(_IMAGE).agg(F.count_distinct(_EXACT).alias(_VALUES))
        )
        added_rows = exact(self._multiset_difference(new, old, names))
        found = added_rows.groupBy(_IMAGE).agg(F.count(F.lit(1)).alias(_FOUND))
        single = F.coalesce(F.col(_VALUES) == 1, F.lit(False))
        told_apart = (F.col(_UPDATED) == 0) & (F.col(_FOUND) == F.col(_WANTED))
        images = self._cache(
            wanted.join(values, on=_IMAGE, how="left")
            .join(found, on=_IMAGE, how="left")
            .withColumn(_SINGLE, single)
            .withColumn(_CERTAIN, single | F.coalesce(told_apart, F.lit(False)))
            .select(_IMAGE, _WANTED, _SINGLE, _CERTAIN)
        )
        if images.where(~F.col(_CERTAIN)).limit(1).count():
            raise self._not_told_apart([version])
        columns = [*[col(name) for name in names], col(COMMIT_VERSION)]
        position = Window.partitionBy(_IMAGE).orderBy(_EXACT)
        same_value = (
            exact(new)
            .withColumn(_POSITION, F.row_number().over(position))
            .join(images.where(F.col(_SINGLE)), on=_IMAGE, how="inner")
            .where(F.col(_POSITION) <= F.col(_WANTED))
        )
        others = added_rows.join(images.where(~F.col(_SINGLE)), on=_IMAGE, how="left_semi")
        return same_value.select(*columns).unionByName(others.select(*columns))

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
