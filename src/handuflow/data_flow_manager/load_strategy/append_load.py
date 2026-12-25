"""Append load strategy: the target holds every row ever added to the source."""

from __future__ import annotations

import uuid
from decimal import Decimal
from functools import reduce
from typing import Any

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DataType,
    DecimalType,
    IntegralType,
    MapType,
    StructType,
    TimestampType,
    VariantType,
)

from ...platform.exceptions import DataFlowError, LoadErrors
from ..lease import is_rewrite_commit
from ..plan_inspection import partition_columns
from .base import (
    MODE_INCREMENTAL,
    MODE_SNAPSHOT_COMPARISON,
    SOURCE_VERSION_COLUMN,
    col,
    row_hash,
    sorted_map,
)
from .feed_values import FEED_END_MICROS, any_altered, feed_image_hash
from .incremental import (
    ALTERED,
    CHANGE_TYPE,
    COMMIT_VERSION,
    IMAGE,
    INSERT,
    TOO_OLD_MARKER,
    UPDATE_POSTIMAGE,
    ChangeSet,
    IncrementalLoadStrategy,
    LoadContext,
    TargetCounts,
    aligned_columns,
    error_text,
)

# Working columns of the snapshot comparison; __x_ names never collide with a business
# column (RESERVED_COLUMN).
_ROW_KEY = "__x_hf_row_key"
_OCCURRENCE = "__x_hf_occurrence"
_L_ROW_KEY = "__x_hf_l_row_key"
_L_OCCURRENCE = "__x_hf_l_occurrence"
_L_COLUMN = "__x_hf_l_"
# Working columns of the exact values of altered inserts.
_EXACT = "__x_hf_exact"
_STORED = "__x_hf_stored"
_UPDATED = "__x_hf_updated"
_SINGLE = "__x_hf_single"
_ALL = "__x_hf_all"
_WANTED = "__x_hf_wanted"
_FOUND = "__x_hf_found"
_HELD = "__x_hf_held"
_NET = "__x_hf_net"
_TAKE = "__x_hf_take"
_VALUES = "__x_hf_values"
_POSITION = "__x_hf_position"
# Delta keeps statistics of a table's first 32 columns by default.
_STATISTICS_COLUMNS = 32
_RANGE_COLUMNS = 6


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
        except DataFlowError as error:  # the version is no longer readable
            if TOO_OLD_MARKER in error_text(error.cause or error):
                raise self._change_data_error(
                    error.cause or error,
                    reason=f"the source's partitioning at version {version} could not be read",
                ) from error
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
            int(row[COMMIT_VERSION]): int(row["altered"])
            for row in probe
            if row[CHANGE_TYPE] == INSERT and row["altered"]
        }
        stored = self._exact_inserts(changes, altered) if altered else None
        if stored is not None:
            versions, exact = stored
            columns = [*[col(name) for name in context.business_columns], col(COMMIT_VERSION)]
            replaced = F.col(ALTERED) & F.col(COMMIT_VERSION).isin(versions)
            inserts = inserts.where(~replaced).select(*columns)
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
        row_key = _value_hash(by_hash, snapshot.schema) if by_hash else F.lit("")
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
        self, changes: DataFrame, altered: dict[int, int]
    ) -> tuple[list[int], DataFrame] | None:
        """The inserted rows of the commits whose values the feed did alter, as the table holds
        them, and those commits. None when it altered none.

        ``altered`` maps a commit to the number of its inserted rows that look altered. An
        inserted row is always in a data file its commit added. Those files are read at that
        commit's own version, and rows are matched by their image: what the feed returns for
        them. When the files hold no value the feed alters, its rows are exact.

        Otherwise the added files can also hold rows the commit updated or copied. The
        inserted rows of an image are certain in three cases only:

        * the added files hold exactly as many rows of that image as the feed has inserts;
        * every row of that image in the added files has the same exact values;
        * the commit updated no row to that image, and the added files hold exactly as many
          rows of it that the removed files did not hold as the feed has inserts.

        In any other case the load fails with CHANGE_FEED_UNAVAILABLE: nothing is guessed.
        """

        versions = sorted(altered)
        try:
            return self._stored_inserts(changes, altered)
        except DataFlowError:
            raise
        except Exception as error:  # noqa: BLE001 - classified, never swallowed
            raise self._change_data_error(
                error, versions=f"{versions[0]}..{versions[-1]}"
            ) from error

    def _stored_inserts(
        self, changes: DataFrame, altered: dict[int, int]
    ) -> tuple[list[int], DataFrame] | None:
        versions = sorted(altered)
        self._too_old: DataFlowError | None = None
        added: dict[int, set[str]] = {}
        removed: dict[int, set[str] | None] = {}
        for version in versions:
            files, before = self._files(version), self._files(version - 1)
            if files is None:
                raise self._not_told_apart([version], "the source cannot be read at this version")
            # Without the version before, every file may be a new one.
            added[version] = files if before is None else files - before
            removed[version] = None if before is None else before - files
        ranges = self._insert_ranges(changes, versions)
        new = self._cache(
            _union([self._stored_rows(v, v, added[v], ranges.get(v, {})) for v in versions])
        )
        by_image = [F.col(COMMIT_VERSION), F.col(IMAGE)]

        def only(change_type: str) -> Column:
            return F.sum(F.when(F.col(CHANGE_TYPE) == change_type, 1).otherwise(0))

        feed = self._cache(
            changes.where(F.col(ALTERED) & F.col(COMMIT_VERSION).isin(versions))
            .groupBy(*by_image)
            .agg(only(INSERT).alias(_WANTED), only(UPDATE_POSTIMAGE).alias(_UPDATED))
        )
        wanted = feed.where(F.col(_WANTED) > 0)
        found = new.groupBy(*by_image).agg(F.count(F.lit(1)).alias(_FOUND))
        lost = _versions(
            wanted.join(found, on=[COMMIT_VERSION, IMAGE], how="left").where(
                # Rows the commit updated are in its added files as well.
                F.coalesce(F.col(_FOUND), F.lit(0)) < F.col(_WANTED) + F.col(_UPDATED)
            )
        )
        inexact = _versions(new.where(F.col(_STORED)))
        # Where every row of the added files was read and none is altered, the feed is exact
        # whatever its rows look like.
        unread = [version for version in lost if version in inexact or version in ranges]
        if unread:
            raise self._not_told_apart(unread)
        if not inexact:
            return None
        self.configuration_context.logging.logger.info(
            "Feed %s: the change feed altered values of rows inserted in the source versions %s "
            "(text that is not valid UTF-8, a timestamp before 1900 or a date in October 1582); "
            "those rows are read from the source's data files.",
            self.feed_id,
            inexact,
        )
        old_parts = [
            self._stored_rows(version - 1, version, files, ranges.get(version, {}))
            for version in inexact
            if (files := removed[version])
        ]
        by_value = [*by_image, F.col(_EXACT)]
        keys = [COMMIT_VERSION, IMAGE]
        new = new.where(F.col(COMMIT_VERSION).isin(inexact))
        values = new.groupBy(*by_value).agg(F.count(F.lit(1)).alias(_FOUND))
        held = F.lit(0)
        if old_parts:
            old = _union(old_parts).groupBy(*by_value).agg(F.count(F.lit(1)).alias(_HELD))
            values = values.join(old, on=[*keys, _EXACT], how="left")
            held = F.coalesce(F.col(_HELD), F.lit(0))
        values = self._cache(
            values.withColumn(_NET, F.greatest(F.col(_FOUND) - held, F.lit(0))).select(
                *by_value, _FOUND, _NET
            )
        )
        known = [version for version in inexact if removed[version] is not None]
        images = values.groupBy(*by_image).agg(
            F.count(F.lit(1)).alias(_VALUES),
            F.sum(F.col(_NET)).alias(_NET),
            F.sum(F.col(_FOUND)).alias(_FOUND),
        )
        judged = self._cache(
            images.join(feed, on=keys, how="left")
            .withColumn(_WANTED, F.coalesce(F.col(_WANTED), F.lit(0)))
            .withColumn(_UPDATED, F.coalesce(F.col(_UPDATED), F.lit(0)))
            .withColumn(_ALL, F.col(_FOUND) == F.col(_WANTED))
            .withColumn(_SINGLE, F.col(_VALUES) == 1)
        )
        is_known = F.col(COMMIT_VERSION).isin(known)
        told_apart = is_known & (F.col(_UPDATED) == 0) & (F.col(_NET) == F.col(_WANTED))
        # A new row that looks like none of the feed's: its image is not to be trusted.
        stray = is_known & (F.col(_WANTED) + F.col(_UPDATED) == 0) & (F.col(_NET) > 0)
        doubtful = _versions(
            judged.where(
                stray | ((F.col(_WANTED) > 0) & ~F.col(_ALL) & ~F.col(_SINGLE) & ~told_apart)
            )
        )
        if doubtful:
            raise self._not_told_apart(doubtful)
        take = values.join(
            judged.where(F.col(_WANTED) > 0).select(*by_image, _WANTED, _SINGLE, _ALL), on=keys
        ).select(
            *by_value,
            F.when(F.col(_ALL), F.col(_FOUND))
            .when(F.col(_SINGLE), F.col(_WANTED))
            .otherwise(F.col(_NET))
            .alias(_TAKE),
        )
        position = Window.partitionBy(*by_value).orderBy(F.col(_EXACT))
        rows = self._cache(
            new.withColumn(_POSITION, F.row_number().over(position))
            .join(take, on=[*keys, _EXACT])
            .where(F.col(_POSITION) <= F.col(_TAKE))
            .drop(_POSITION, _TAKE, _EXACT, _STORED, IMAGE)
        )
        counts = {
            int(row[COMMIT_VERSION]): int(row["count"])
            for row in rows.groupBy(COMMIT_VERSION).count().collect()
        }
        wrong = [version for version in inexact if counts.get(version, 0) != altered[version]]
        if wrong:
            raise self._not_told_apart(wrong)
        return inexact, self._business_changes(rows)

    def _not_told_apart(self, versions: list[int], detail: str | None = None) -> DataFlowError:
        listed = ", ".join(str(version) for version in versions)
        reason = (
            "the change feed can have altered values of inserted rows (text that is not "
            "valid UTF-8, a timestamp before 1900 or a date in October 1582), and the inserted "
            "rows cannot be told for certain"
        )
        if self._too_old is not None:
            return self._change_data_error(
                self._too_old.cause or self._too_old, versions=listed, reason=reason
            )
        return DataFlowError(
            LoadErrors.CHANGE_FEED_UNAVAILABLE,
            feed=self.feed_id,
            source=self.load_manifest.source_address.table_identifier,
            versions=listed,
            reason=f"{reason}: {detail or 'updated or copied rows look the same'}",
        )

    def _files(self, version: int) -> set[str] | None:
        """The source's data files at ``version``; None when it is no longer readable."""

        try:
            return set(self._read_source_table(version).inputFiles())
        except DataFlowError as error:
            # Often the rows are certain without it; if not, this is what to tell.
            if TOO_OLD_MARKER in error_text(error.cause or error):
                self._too_old = error
            return None

    def _stored_rows(
        self, version: int, commit: int, files: set[str], within: dict[str, Column]
    ) -> DataFrame:
        """The rows of ``files`` at ``version`` that look altered in the feed, uncast.

        Each has its image, a hash of its exact values, and whether the feed does alter it.
        ``within`` holds for every row looked for; it only lets Delta skip files.
        """

        raw = self._read_source_table(version)
        # inputFiles() gives plain paths, the metadata percent-encoded ones (a + is a +).
        encoded = raw.metadataColumn("_metadata").getField("file_path")
        path = F.url_decode(F.replace(encoded, F.lit("+"), F.lit("%2B")))
        rows = raw.where(path.isin(sorted(files)))
        present = {name.lower() for name in raw.columns}
        for name, condition in within.items():
            if name.lower() in present:  # a commit can add a column
                rows = rows.where(condition)
        schema = StructType(self._used_fields(self._source_schema_at_v()))
        aligned = self._align_segment(
            rows.withColumn(CHANGE_TYPE, F.lit(INSERT)).withColumn(
                COMMIT_VERSION, F.lit(commit).cast("long")
            ),
            version,
            schema,
            self._renames(),
        )
        values = [(col(field_.name), field_.dataType) for field_ in schema.fields]
        return (
            aligned.where(any_altered(values))
            .withColumn(_STORED, any_altered(values, stored=True))
            .withColumn(_EXACT, _value_hash(schema.fieldNames(), schema))
            .withColumn(
                IMAGE, feed_image_hash([(field_.name, field_.dataType) for field_ in schema.fields])
            )
        )

    def _insert_ranges(
        self, changes: DataFrame, versions: list[int]
    ) -> dict[int, dict[str, Column]]:
        """Per commit, ranges of plain columns that hold every inserted row looked for.

        Delta skips data files by them (it does not by path), so a small commit to a large
        table does not read the whole table. Columns the feed can alter are not used, nor
        any column when one was renamed or dropped in the range.
        """

        moved = ("RENAME COLUMN", "DROP COLUMN", "DROP COLUMNS")
        if any(row["operation"] in moved for row in self._history):
            return {}
        loaded = {field_.name: field_.dataType for field_ in changes.schema.fields}
        names = [
            field_.name
            for field_ in self._source_schema_at_v().fields[:_STATISTICS_COLUMNS]
            if isinstance(field_.dataType, IntegralType | DecimalType | TimestampType)
            and loaded.get(field_.name) == field_.dataType
        ][:_RANGE_COLUMNS]
        if not names:
            return {}

        def plain(name: str) -> Column:
            value = col(name)
            return F.unix_micros(value) if isinstance(loaded[name], TimestampType) else value

        rows = (
            changes.where(
                F.col(ALTERED)
                & (F.col(CHANGE_TYPE) == INSERT)
                & F.col(COMMIT_VERSION).isin(versions)
            )
            .groupBy(COMMIT_VERSION)
            .agg(
                F.count(F.lit(1)).alias("rows"),
                *[F.min(plain(name)).alias(f"low{n}") for n, name in enumerate(names)],
                *[F.max(plain(name)).alias(f"high{n}") for n, name in enumerate(names)],
                *[F.count(col(name)).alias(f"held{n}") for n, name in enumerate(names)],
            )
            .collect()
        )
        ranges: dict[int, dict[str, Column]] = {}
        for row in rows:
            conditions: dict[str, Column] = {}
            for n, name in enumerate(names):
                low, high = row[f"low{n}"], row[f"high{n}"]
                if row[f"held{n}"] != row["rows"]:
                    continue
                if isinstance(loaded[name], TimestampType):
                    if low < FEED_END_MICROS:
                        continue
                    bounds = F.timestamp_micros(F.lit(low)), F.timestamp_micros(F.lit(high))
                else:
                    # As text: a literal of a DECIMAL can need more digits than its type.
                    bounds = (
                        F.lit(f"{low:f}" if isinstance(low, Decimal) else str(low)),
                        F.lit(f"{high:f}" if isinstance(high, Decimal) else str(high)),
                    )
                    bounds = bounds[0].cast(loaded[name]), bounds[1].cast(loaded[name])
                conditions[name] = col(name).between(*bounds)
            if conditions:
                ranges[int(row[COMMIT_VERSION])] = conditions
        return ranges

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


def _union(frames: list[DataFrame]) -> DataFrame:
    return reduce(lambda left, right: left.unionByName(right), frames)


def _versions(rows: DataFrame) -> list[int]:
    """The commit versions in ``rows``, sorted."""

    return sorted(int(row[0]) for row in rows.select(COMMIT_VERSION).distinct().collect())


def _value_hash(columns: list[str], schema: StructType) -> Column:
    """``row_hash`` that also tells apart VARIANT values with one JSON text.

    '2020-01-01' as a string and as a date are two values, but to_json writes both the same.
    Only used within one load: the recorded row hash stays as documented. An array that mixes
    types inside a VARIANT shows as such, not which element has which type.
    """

    wanted = {name.lower() for name in columns}
    types = [
        known.alias(field_.name)
        for field_ in schema.fields
        if field_.name.lower() in wanted
        and (known := _variant_types(col(field_.name), field_.dataType)) is not None
    ]
    plain = row_hash(columns, schema)
    return F.sha2(F.concat(plain, F.to_json(F.struct(*types))), 256) if types else plain


def _variant_types(value: Column, data_type: DataType) -> Column | None:
    """The types held by the VARIANT values in ``value``; None when its type has none."""

    if isinstance(data_type, VariantType):
        return F.schema_of_variant(value)
    if isinstance(data_type, ArrayType):
        element_type = data_type.elementType
        if not _holds_variant(element_type):
            return None
        return F.transform(value, lambda item: _known_types(item, element_type))
    if isinstance(data_type, MapType):  # a VARIANT cannot be a map key
        value_type = data_type.valueType
        if not _holds_variant(value_type):
            return None
        return F.transform(
            F.map_values(sorted_map(value)), lambda item: _known_types(item, value_type)
        )
    if isinstance(data_type, StructType):
        parts = [
            known.alias(field_.name)
            for field_ in data_type.fields
            if (known := _variant_types(value.getField(field_.name), field_.dataType)) is not None
        ]
        return F.struct(*parts) if parts else None
    return None


def _known_types(value: Column, data_type: DataType) -> Column:
    known = _variant_types(value, data_type)
    return F.lit(None) if known is None else known


def _holds_variant(data_type: DataType) -> bool:
    if isinstance(data_type, ArrayType):
        return _holds_variant(data_type.elementType)
    if isinstance(data_type, MapType):
        return _holds_variant(data_type.valueType)
    if isinstance(data_type, StructType):
        return any(_holds_variant(field_.dataType) for field_ in data_type.fields)
    return isinstance(data_type, VariantType)


def _needs_hash(data_type: DataType) -> bool:
    """Whether Spark cannot compare a column of this type (MAP or VARIANT, also nested)."""

    if isinstance(data_type, MapType | VariantType):
        return True
    if isinstance(data_type, ArrayType):
        return _needs_hash(data_type.elementType)
    if isinstance(data_type, StructType):
        return any(_needs_hash(field_.dataType) for field_ in data_type.fields)
    return False
