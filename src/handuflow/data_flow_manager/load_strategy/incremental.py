"""The load sequence shared by the change-feed load types.

APPEND_LOAD, INCREMENTAL_CDC and SCD_TYPE_2 follow the same steps
(docs/load-types.md, "The standard load sequence"):

1. pin the source version ``V``;
2. read the last loaded version ``L`` from the target's ``handuflow.sourceVersion``;
3. check the preconditions;
4. decide: initial load (``L`` unset), unchanged (``L == V``), incremental
   (``L < V``) or SOURCE_VERSION_REGRESSED (``L > V``);
5. write the staging table with the change set and the metadata columns;
6. load the target from staging in one Delta commit;
7. record ``handuflow.sourceVersion`` and ``handuflow.loadType``;
8. maintain the target (partitioning, OPTIMIZE, VACUUM);
9. return a LoadResult.

Each strategy only says how the change set is built (keyed or not) and how
staging is loaded into the target.
"""

from __future__ import annotations

from abc import abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from ...platform.exceptions import DataFlowError, HanduflowError, LoadErrors
from ..dataclass.load_result import LoadResult
from .base import (
    CHANGE_FEED_COLUMNS,
    LOAD_TYPE_PROPERTY,
    METADATA_COLUMNS,
    MODE_INCREMENTAL,
    MODE_INITIAL,
    MODE_SNAPSHOT_COMPARISON,
    MODE_UNCHANGED,
    SOURCE_TABLE_ID_PROPERTY,
    SOURCE_VERSION_COLUMN,
    SOURCE_VERSION_PROPERTY,
    LoadStrategy,
    TableState,
    col,
    load_timestamp,
    quote,
    row_hash,
)

# Change feed columns used while building the change set.
CHANGE_TYPE = "_change_type"
COMMIT_VERSION = "_commit_version"
INSERT = "insert"
UPDATE_PREIMAGE = "update_preimage"
UPDATE_POSTIMAGE = "update_postimage"
DELETE = "delete"

# Staging column of INCREMENTAL_CDC and SCD_TYPE_2: "upsert" or "delete".
# It is never written to the target.
CHANGE_COLUMN = "__x_change"
UPSERT = "upsert"
DELETE_CHANGE = "delete"

# Working columns; never staged.
_IS_UPSERT = "__hf_is_upsert"
_NULL_KEY = "__hf_null_key"
_COMPARE_HASH = "__hf_compare_hash"

CHANGE_FEED_ENABLED_PROPERTY = "delta.enableChangeDataFeed"


@dataclass(slots=True)
class SourceState:
    """The source as pinned for this load."""

    version: int
    columns: list[str]
    state: TableState

    @property
    def table_id(self) -> str | None:
        return self.state.table_id


@dataclass(slots=True)
class ChangeSet:
    """The rows to stage (business columns, metadata columns, and __x_change when keyed)."""

    frame: DataFrame
    rows_read: int
    mode: str


@dataclass(slots=True)
class TargetCounts:
    """What the target commit did."""

    inserted: int = 0
    updated: int = 0
    deleted: int = 0

    @property
    def written(self) -> int:
        return self.inserted + self.updated


@dataclass(slots=True)
class LoadContext:
    """Everything a strategy's target step needs about this load."""

    source_version: int
    last_version: int | None
    load_time: datetime
    business_columns: list[str]
    key: list[str]
    target_columns: list[str] = field(default_factory=lambda: list[str]())


class IncrementalLoadStrategy(LoadStrategy):
    """Base of the change-feed load types. Subclasses load staging into the target."""

    #: INCREMENTAL_CDC and SCD_TYPE_2 match on the business key; APPEND_LOAD does not.
    KEYED: bool = True

    # ------------------------------------------------------------ sequence

    def execute(self) -> LoadResult:
        started_at = datetime.now()
        load_time = load_timestamp()
        logger = self.configuration_context.logging.logger
        source = self.load_manifest.source_address
        target = self.load_manifest.target_address

        self._check_configuration()
        self._check_vacuum_retention()

        # 1. Pin the source version.
        pinned = self._pin_source()
        snapshot = self._read_snapshot(pinned.version)
        business_columns = list(snapshot.columns)

        # 2. The last loaded version, from the target.
        target_state = self._describe_table(target)
        last_version = target_state.source_version if target_state is not None else None

        # 3. Preconditions. Any failure stops the load before anything is written.
        self._check_target_ownership(target_state)
        self._check_change_feed_enabled(pinned)
        # The change feed adds _change_type, _commit_version and _commit_timestamp, so
        # the source itself must not have them; every other reserved name is checked
        # on the business columns (enforce_schema may leave a reserved column out).
        self._check_reserved_columns(
            [name for name in pinned.columns if name.lower() in CHANGE_FEED_COLUMNS]
        )
        self._check_reserved_columns(business_columns)
        key = self._check_key_columns(business_columns) if self.KEYED else []
        self._key = key

        # 4. Decide what to do.
        if target_state is not None:
            self._check_not_regressed(target_state, pinned)
            if last_version is None:  # _check_target_ownership guarantees it
                raise RuntimeError("managed target without a recorded source version")
            if last_version == pinned.version:
                logger.info(
                    "Feed %s: source %s is unchanged at version %d; nothing is loaded.",
                    self.feed_id,
                    source.table_identifier,
                    pinned.version,
                )
                return self._result(
                    started_at,
                    mode=MODE_UNCHANGED,
                    source_version=pinned.version,
                    target_version=self._read_delta_version(target),
                )
            self._check_schema_compatible(snapshot.schema)

        context = LoadContext(
            source_version=pinned.version,
            last_version=last_version,
            load_time=load_time,
            business_columns=business_columns,
            key=key,
            target_columns=(
                list(self.spark_session.table(target.table_identifier).columns)
                if target_state is not None
                else []
            ),
        )

        if target_state is None:
            change_set = self._initial_change_set(snapshot, context)
        else:
            start = self._start_version(context)
            if start is None:
                # APPEND_LOAD: an earlier attempt already appended this range.
                self._record_progress(pinned)
                self._maintain(target)
                return self._result(
                    started_at,
                    mode=MODE_INCREMENTAL,
                    source_version=pinned.version,
                    target_version=self._read_delta_version(target),
                )
            change_set = self._incremental_change_set(snapshot, start, context)

        # 5. Write the staging table.
        staged = self._write_staging(change_set.frame)

        # 6. Load the target from staging, in one commit.
        self._target_prep()
        if target_state is None:
            counts = self._create_target(staged, context, pinned)
        else:
            counts = self._load_target(staged, context)
            # 7. Record progress. (The initial load records it in the creating commit.)
            self._record_progress(pinned)

        # 8. Maintain.
        self._maintain(target)

        logger.info(
            "Feed %s: %s load of %s (versions %s..%d) into %s: %d read, %d inserted, "
            "%d updated, %d deleted.",
            self.feed_id,
            change_set.mode.lower(),
            source.table_identifier,
            "-" if last_version is None else last_version + 1,
            pinned.version,
            target.table_identifier,
            change_set.rows_read,
            counts.inserted,
            counts.updated,
            counts.deleted,
        )

        # 9. Report.
        return self._result(
            started_at,
            mode=change_set.mode,
            source_version=pinned.version,
            target_version=self._read_delta_version(target),
            read=change_set.rows_read,
            inserted=counts.inserted,
            updated=counts.updated,
            deleted=counts.deleted,
            written=counts.written,
        )

    # --------------------------------------------------- strategy contract

    @abstractmethod
    def _initial_target_frame(self, staged: DataFrame, context: LoadContext) -> DataFrame:
        """The rows and columns the initial load creates the target with."""

    @abstractmethod
    def _load_target(self, staged: DataFrame, context: LoadContext) -> TargetCounts:
        """Load staging into the existing target in one Delta commit."""

    def _start_version(self, context: LoadContext) -> int | None:
        """The version after which changes are read; None when there is nothing to load."""

        if context.last_version is None:
            raise RuntimeError("incremental step without a last loaded version")
        return context.last_version

    # ----------------------------------------------------------- steps 1-3

    def _check_configuration(self) -> None:
        custom_selection = self.load_manifest.feed_specs.custom_selection
        if custom_selection is not None and custom_selection.enabled:
            raise DataFlowError(
                LoadErrors.CUSTOM_SELECTION_NOT_SUPPORTED,
                feed=self.feed_id,
                load_type=self.LOAD_TYPE,
            )

    def _pin_source(self) -> SourceState:
        """Read the source's latest Delta version V, its table id and its columns."""

        source = self.load_manifest.source_address
        # Raises SOURCE_NOT_FOUND / SOURCE_UNREADABLE.
        columns = list(self._read_source_table().columns)
        state = self._describe_table(source)
        version = self._read_delta_version(source)
        if state is None or not state.is_delta or version < 0:
            raise DataFlowError(
                LoadErrors.CHANGE_FEED_NOT_ENABLED,
                feed=self.feed_id,
                source=source.table_identifier,
                reason="the source is not a Delta table",
            )
        return SourceState(version=version, columns=columns, state=state)

    def _check_change_feed_enabled(self, pinned: SourceState) -> None:
        value = pinned.state.properties.get(CHANGE_FEED_ENABLED_PROPERTY, "")
        if value.strip().lower() != "true":
            raise DataFlowError(
                LoadErrors.CHANGE_FEED_NOT_ENABLED,
                feed=self.feed_id,
                source=self.load_manifest.source_address.table_identifier,
            )

    def _check_target_ownership(self, target_state: TableState | None) -> None:
        if target_state is None:
            return
        target = self.load_manifest.target_address.table_identifier
        if target_state.load_type is None:
            raise DataFlowError(
                LoadErrors.TARGET_NOT_MANAGED,
                feed=self.feed_id,
                target=target,
                reason=f"{LOAD_TYPE_PROPERTY} is not set",
            )
        if target_state.load_type != self.LOAD_TYPE:
            raise DataFlowError(
                LoadErrors.LOAD_TYPE_MISMATCH,
                feed=self.feed_id,
                target=target,
                target_load_type=target_state.load_type,
                load_type=self.LOAD_TYPE,
            )
        if target_state.source_version is None:
            raise DataFlowError(
                LoadErrors.TARGET_NOT_MANAGED,
                feed=self.feed_id,
                target=target,
                reason=f"{SOURCE_VERSION_PROPERTY} is not set",
            )

    def _check_key_columns(self, business_columns: list[str]) -> list[str]:
        """Return the business key, resolved to the change set's column names."""

        by_lower = {name.lower(): name for name in business_columns}
        key = self.business_key()
        missing = [name for name in key if name.lower() not in by_lower]
        if not key or missing:
            raise DataFlowError(
                LoadErrors.KEY_COLUMN_MISSING,
                feed=self.feed_id,
                source=self.load_manifest.source_address.table_identifier,
                key=key,
                missing=missing or key,
            )
        return [by_lower[name.lower()] for name in key]

    def _check_not_regressed(self, target_state: TableState, pinned: SourceState) -> None:
        last_version = target_state.source_version
        recorded_id = target_state.source_table_id
        source = self.load_manifest.source_address.table_identifier
        if (
            recorded_id is not None
            and pinned.table_id is not None
            and recorded_id != pinned.table_id
        ):
            raise DataFlowError(
                LoadErrors.SOURCE_VERSION_REGRESSED,
                feed=self.feed_id,
                source=source,
                reason="the source table was recreated (its Delta table id changed)",
                recorded_table_id=recorded_id,
                table_id=pinned.table_id,
            )
        if last_version is not None and last_version > pinned.version:
            raise DataFlowError(
                LoadErrors.SOURCE_VERSION_REGRESSED,
                feed=self.feed_id,
                source=source,
                source_version=pinned.version,
                last_loaded_version=last_version,
            )

    def _check_schema_compatible(self, schema: StructType) -> None:
        """SCHEMA_CHANGE_INCOMPATIBLE when a column in both source and target changed type."""

        target = self.load_manifest.target_address.table_identifier
        target_types = {
            field.name.lower(): field.dataType for field in self.spark_session.table(target).schema
        }
        changed = [
            (
                field.name,
                target_types[field.name.lower()].simpleString(),
                field.dataType.simpleString(),
            )
            for field in schema.fields
            if field.name.lower() in target_types
            and target_types[field.name.lower()].simpleString() != field.dataType.simpleString()
        ]
        if changed:
            raise DataFlowError(
                LoadErrors.SCHEMA_CHANGE_INCOMPATIBLE,
                feed=self.feed_id,
                target=target,
                columns={name: f"{old} -> {new}" for name, old, new in changed},
            )

    # -------------------------------------------------------- source reads

    def _business(self, frame: DataFrame, keep: tuple[str, ...] = ()) -> DataFrame:
        """The business columns (enforce_schema applied), followed by ``keep``."""

        enforce_schema = self.load_manifest.feed_specs.enforce_schema
        if enforce_schema is not None:
            return self._apply_enforce_schema(frame, enforce_schema, keep)
        business = [name for name in frame.columns if name.lower() not in CHANGE_FEED_COLUMNS]
        return frame.select(*[col(name) for name in business], *[col(name) for name in keep])

    def _read_snapshot(self, version: int) -> DataFrame:
        """The source's business columns as of ``version``."""

        return self._business(self._read_source_table(version))

    def _read_old_snapshot(self, version: int) -> DataFrame:
        """A snapshot for the comparison; CHANGE_FEED_UNAVAILABLE when it cannot be read."""

        try:
            frame = self._read_snapshot(version)
            frame.limit(1).collect()
        except HanduflowError:
            raise
        except Exception as error:  # noqa: BLE001 - any failure means the version is gone
            raise DataFlowError(
                LoadErrors.CHANGE_FEED_UNAVAILABLE,
                cause=error,
                feed=self.feed_id,
                source=self.load_manifest.source_address.table_identifier,
                reason=f"the source snapshot at version {version} is no longer readable",
            ) from error
        return frame

    def _read_change_feed(self, start: int, end: int) -> DataFrame:
        """The change feed for versions start..end: business columns, change type, version."""

        source = self.load_manifest.source_address.table_identifier
        frame = (
            self.spark_session.read.format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", start)
            .option("endingVersion", end)
            .table(source)
        )
        return self._business(frame, keep=(CHANGE_TYPE, COMMIT_VERSION))

    def _restore_commits(self, start: int, end: int) -> list[int]:
        """The RESTORE commits in versions start..end.

        CHANGE_FEED_UNAVAILABLE when the source's history no longer holds every
        version of the range.
        """

        source = self.load_manifest.source_address.table_identifier
        rows = (
            DeltaTable.forName(self.spark_session, source)
            .history()
            .where((F.col("version") >= start) & (F.col("version") <= end))
            .select("version", "operation")
            .collect()
        )
        versions = {int(row["version"]) for row in rows}
        missing = sorted(set(range(start, end + 1)) - versions)
        if missing:
            raise DataFlowError(
                LoadErrors.CHANGE_FEED_UNAVAILABLE,
                feed=self.feed_id,
                source=source,
                reason="the source's history no longer holds these versions",
                missing_versions=_version_ranges(missing),
            )
        return sorted(int(row["version"]) for row in rows if row["operation"] == "RESTORE")

    def _probe_change_feed(self, start: int, end: int) -> tuple[DataFrame, list[Any]]:
        """Return the change feed for start..end, and its rows per commit and change type.

        The probe reads the whole change feed once. Every failure to read it
        (change data vacuumed, recorded before the change feed was enabled, or
        not readable across a schema change) is CHANGE_FEED_UNAVAILABLE.
        """

        null_key = F.lit(False)
        for name in self.business_key_columns:
            null_key = null_key | col(name).isNull()
        try:
            changes = self._read_change_feed(start, end)
            return changes, (
                changes.groupBy(COMMIT_VERSION, CHANGE_TYPE)
                .agg(
                    F.count(F.lit(1)).alias("rows"),
                    F.sum(F.when(null_key, 1).otherwise(0)).alias("null_keys"),
                )
                .collect()
            )
        except HanduflowError:
            raise
        except Exception as error:  # noqa: BLE001 - the change data could not be read
            raise DataFlowError(
                LoadErrors.CHANGE_FEED_UNAVAILABLE,
                cause=error,
                feed=self.feed_id,
                source=self.load_manifest.source_address.table_identifier,
                versions=f"{start}..{end}",
            ) from error

    @property
    def business_key_columns(self) -> list[str]:
        """The business key as the change set names it (empty for APPEND_LOAD)."""

        return list(getattr(self, "_key", []))

    # ---------------------------------------------------------- change sets

    def _initial_change_set(self, snapshot: DataFrame, context: LoadContext) -> ChangeSet:
        if self.KEYED:
            self._check_snapshot_keys(snapshot, context.source_version)
        rows = snapshot.count()
        frame = self._stage_frame(snapshot, context, F.lit(context.source_version), F.lit(True))
        return ChangeSet(frame=frame, rows_read=rows, mode=MODE_INITIAL)

    def _incremental_change_set(
        self, snapshot: DataFrame, start: int, context: LoadContext
    ) -> ChangeSet:
        restores = self._restore_commits(start + 1, context.source_version)
        if restores:
            self.configuration_context.logging.logger.warning(
                "Feed %s: the source's history has RESTORE commits %s in versions %d..%d, so "
                "the change feed cannot be trusted; the changes are worked out by comparing "
                "the source snapshots at versions %d and %d instead.",
                self.feed_id,
                restores,
                start + 1,
                context.source_version,
                start,
                context.source_version,
            )
            old = self._read_old_snapshot(start)
            return self._snapshot_change_set(snapshot, old, context)

        changes, probe = self._probe_change_feed(start + 1, context.source_version)
        return self._change_feed_change_set(changes, probe, context)

    def _stage_frame(
        self,
        frame: DataFrame,
        context: LoadContext,
        source_version: Column,
        is_upsert: Column,
    ) -> DataFrame:
        """Add the metadata columns (and __x_change for keyed types) to change rows."""

        extra: tuple[Column, ...] = ()
        if self.KEYED:
            extra = (
                F.when(is_upsert, F.lit(UPSERT))
                .otherwise(F.lit(DELETE_CHANGE))
                .alias(CHANGE_COLUMN),
            )
        return self._add_metadata(
            frame, context.business_columns, context.load_time, source_version, extra
        )

    def _check_snapshot_keys(self, snapshot: DataFrame, version: int) -> None:
        """NULL_KEY / DUPLICATE_KEY for a whole snapshot."""

        key = self.business_key_columns
        null_key = F.lit(False)
        for name in key:
            null_key = null_key | col(name).isNull()
        if snapshot.where(null_key).limit(1).count():
            raise DataFlowError(
                LoadErrors.NULL_KEY,
                feed=self.feed_id,
                key=key,
                source_version=version,
            )
        duplicate = (
            snapshot.groupBy(*[col(name) for name in key])
            .count()
            .where(F.col("count") > 1)
            .limit(1)
            .collect()
        )
        if duplicate:
            raise DataFlowError(
                LoadErrors.DUPLICATE_KEY,
                feed=self.feed_id,
                key=key,
                value={name: duplicate[0][name] for name in key},
                source_version=version,
            )

    def _change_feed_change_set(
        self, changes: DataFrame, probe: list[Any], context: LoadContext
    ) -> ChangeSet:
        """Reduce the change feed to at most one change per key (keyed load types)."""

        key = self.business_key_columns
        rows_read = sum(int(row["rows"]) for row in probe)
        null_versions = sorted({int(row[COMMIT_VERSION]) for row in probe if row["null_keys"]})
        if null_versions:
            raise DataFlowError(
                LoadErrors.NULL_KEY,
                feed=self.feed_id,
                key=key,
                commit_versions=null_versions,
            )

        flagged = changes.withColumn(_IS_UPSERT, F.col(CHANGE_TYPE).isin(INSERT, UPDATE_POSTIMAGE))
        duplicate = (
            flagged.where(F.col(_IS_UPSERT))
            .groupBy(*[col(name) for name in key], F.col(COMMIT_VERSION))
            .count()
            .where(F.col("count") > 1)
            .limit(1)
            .collect()
        )
        if duplicate:
            raise DataFlowError(
                LoadErrors.DUPLICATE_KEY,
                feed=self.feed_id,
                key=key,
                value={name: duplicate[0][name] for name in key},
                commit_version=int(duplicate[0][COMMIT_VERSION]),
            )

        # Within a commit an insert/postimage makes an upsert, otherwise a delete;
        # across commits the highest commit version wins.
        latest = Window.partitionBy(*[col(name) for name in key]).orderBy(
            F.col(COMMIT_VERSION).desc(), F.col(_IS_UPSERT).desc()
        )
        reduced = flagged.withColumn("__hf_rank", F.row_number().over(latest)).where(
            F.col("__hf_rank") == 1
        )
        frame = self._stage_frame(reduced, context, F.col(COMMIT_VERSION), F.col(_IS_UPSERT))
        return ChangeSet(frame=frame, rows_read=rows_read, mode=MODE_INCREMENTAL)

    def _snapshot_change_set(
        self, snapshot: DataFrame, old: DataFrame, context: LoadContext
    ) -> ChangeSet:
        """Compare the snapshots at L and V on the key and the row hash (keyed load types)."""

        key = self.business_key_columns
        missing = [name for name in key if name not in old.columns]
        if missing:
            raise DataFlowError(
                LoadErrors.KEY_COLUMN_MISSING,
                feed=self.feed_id,
                key=key,
                missing=missing,
                reason="missing from the older source snapshot",
            )
        self._check_snapshot_keys(snapshot, context.source_version)
        rows_read = snapshot.count() + old.count()

        new_hashed = snapshot.withColumn(_COMPARE_HASH, row_hash(list(snapshot.columns)))
        old_hashed = old.withColumn(_COMPARE_HASH, row_hash(list(old.columns)))
        upserts = new_hashed.join(
            old_hashed.select(*[col(name) for name in key], F.col(_COMPARE_HASH)),
            on=[*key, _COMPARE_HASH],
            how="left_anti",
        ).drop(_COMPARE_HASH)
        deletes = (
            old.join(snapshot.select(*[col(name) for name in key]), on=key, how="left_anti")
            .dropDuplicates(key)
            .select(*aligned_columns(old, snapshot.schema))
        )
        frame = self._stage_frame(
            upserts.withColumn(_IS_UPSERT, F.lit(True)).unionByName(
                deletes.withColumn(_IS_UPSERT, F.lit(False))
            ),
            context,
            F.lit(context.source_version),
            F.col(_IS_UPSERT),
        )
        return ChangeSet(frame=frame, rows_read=rows_read, mode=MODE_SNAPSHOT_COMPARISON)

    # ------------------------------------------------------------- target

    def _create_target(
        self, staged: DataFrame, context: LoadContext, pinned: SourceState
    ) -> TargetCounts:
        """Initial load: create the target, its data and its properties in one commit."""

        target = self.load_manifest.target_address.table_identifier
        writer = self._initial_target_frame(staged, context).writeTo(target).using("delta")
        for key, value in self._progress_properties(pinned).items():
            writer = writer.tableProperty(key, value)
        partition_columns = self.load_manifest.feed_specs.partition_columns
        if partition_columns:
            writer = writer.partitionedBy(*[col(name) for name in partition_columns])
        writer.create()
        _, metrics = self._last_commit(self.load_manifest.target_address)
        inserted = int(metrics.get("numOutputRows", 0))
        return TargetCounts(inserted=inserted)

    def _progress_properties(self, pinned: SourceState) -> dict[str, str]:
        properties = {
            SOURCE_VERSION_PROPERTY: str(pinned.version),
            LOAD_TYPE_PROPERTY: self.LOAD_TYPE,
        }
        if pinned.table_id is not None:
            properties[SOURCE_TABLE_ID_PROPERTY] = pinned.table_id
        return properties

    def _record_progress(self, pinned: SourceState) -> None:
        self._set_table_properties(
            self.load_manifest.target_address, self._progress_properties(pinned)
        )

    def _business_assignments(
        self, context: LoadContext, source_alias: str = "s"
    ) -> dict[str, Column]:
        """Target column -> staging value for the business and metadata columns.

        A column the target has but the source no longer has is set to NULL, so
        rows loaded after the removal have NULL there; a new source column is
        added to the target by the MERGE's schema evolution.
        """

        staged = {name.lower() for name in context.business_columns}
        assignments: dict[str, Column] = {
            name: F.col(f"{source_alias}.{quote(name)}")
            for name in [*context.business_columns, *METADATA_COLUMNS]
        }
        reserved = {name.lower() for name in METADATA_COLUMNS}
        for name in context.target_columns:
            lowered = name.lower()
            if lowered in staged or lowered in reserved or lowered.startswith("__x_"):
                continue
            assignments[name] = F.lit(None)
        return assignments


def aligned_columns(frame: DataFrame, schema: StructType) -> list[Column]:
    """``frame``'s columns projected onto ``schema``: missing ones are NULL, types cast."""

    present = {name.lower(): name for name in frame.columns}
    columns: list[Column] = []
    for field_ in schema.fields:
        name = present.get(field_.name.lower())
        value = col(name) if name is not None else F.lit(None)
        columns.append(value.cast(field_.dataType).alias(field_.name))
    return columns


def _version_ranges(versions: list[int]) -> str:
    """[1, 2, 3, 7] -> '1..3, 7'."""

    ranges: list[str] = []
    first = previous = versions[0]
    for version in versions[1:]:
        if version != previous + 1:
            ranges.append(f"{first}..{previous}" if first != previous else str(first))
            first = version
        previous = version
    ranges.append(f"{first}..{previous}" if first != previous else str(first))
    return ", ".join(ranges)


__all__ = [
    "CHANGE_COLUMN",
    "DELETE_CHANGE",
    "SOURCE_VERSION_COLUMN",
    "UPSERT",
    "ChangeSet",
    "IncrementalLoadStrategy",
    "LoadContext",
    "TargetCounts",
]
