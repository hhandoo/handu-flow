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

import json
import re
from abc import abstractmethod
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime
from functools import reduce
from typing import Any

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, Row, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DataType, MapType, StringType, StructField, StructType

from ...platform.exceptions import DataFlowError, HanduflowError, LoadErrors
from ..dataclass.load_result import LoadResult
from ..driver_commit import DriverCommitUnavailable, partitioning_in_log, schema_in_log
from ..housekeeping import RECORD_AFTER_SECONDS
from ..lease import FencedWrite, skips_files
from ..plan_inspection import partition_columns
from ..run_snapshot import ProgressAhead, classify_progress_ahead, superseded_error
from .base import (
    CHANGE_COLUMN,
    CHANGE_FEED_COLUMNS,
    DELETE_CHANGE,
    LOAD_TYPE_PROPERTY,
    METADATA_COLUMNS,
    MODE_INCREMENTAL,
    MODE_INITIAL,
    MODE_SNAPSHOT_COMPARISON,
    MODE_UNCHANGED,
    ROW_HASH_COLUMN,
    SOURCE_TABLE_ID_PROPERTY,
    SOURCE_VERSION_COLUMN,
    SOURCE_VERSION_PROPERTY,
    UPSERT,
    LoadStrategy,
    TableState,
    TargetMoved,
    col,
    creation_properties,
    is_reserved_column,
    load_timestamp,
    partition_column,
    quote,
    row_hash,
)
from .feed_values import any_altered, feed_image_hash
from .fencing import CreateRaced, check_pin_table_id, creating, pin_version, snapshot_pin

# Change feed columns used while building the change set.
CHANGE_TYPE = "_change_type"
COMMIT_VERSION = "_commit_version"
INSERT = "insert"
UPDATE_PREIMAGE = "update_preimage"
UPDATE_POSTIMAGE = "update_postimage"
DELETE = "delete"

# Working columns; never staged. Names starting with __x_ are reserved (RESERVED_COLUMN),
# so a working column never collides with a business column.
_IS_UPSERT = "__x_hf_is_upsert"
_COMPARE_HASH = "__x_hf_compare_hash"
_RANK = "__x_hf_rank"
_FILE = "__x_hf_file"
# Whether the change feed may have altered a value of the row, or of its key (feed_values).
ALTERED = "__x_hf_altered"
ALTERED_KEY = "__x_hf_altered_key"
# What such a row, or for keyed loads its key, looks like in the feed (feed_values).
IMAGE = "__x_hf_image"
# Working columns of the per-key consistency check.
_NET = "__x_hf_net"
_RUNNING = "__x_hf_running"
_AMBIGUOUS = "__x_hf_ambiguous"
_ROWS = "__x_hf_rows"
_AT_V = "__x_hf_at_v"
_AT_L = "__x_hf_at_l"

# Up to this many key images (64 characters each) are broadcast.
_BROADCAST_IMAGES = 500_000

CHANGE_FEED_ENABLED_PROPERTY = "delta.enableChangeDataFeed"
TIMESTAMP_NTZ_FEATURE = "timestampNtz"

#: Target property an operator sets to make the next run compare source snapshots
#: instead of reading the change feed (the non-destructive CHANGE_FEED_UNAVAILABLE
#: recovery). The load removes it once it has recorded its progress.
NEXT_LOAD_MODE_PROPERTY = "handuflow.nextLoadMode"
# Recorded with the progress by INCREMENTAL_CDC and SCD_TYPE_2: a JSON list of the target's
# business columns the last load did not supply (dropped from the source, or left out of
# enforce_schema). Their rows keep old values, so a change feed cannot bring them up to date.
STALE_COLUMNS_PROPERTY = "handuflow.staleColumns"

# Delta refuses to read a version older than the table's delta.deletedFileRetentionDuration
# (7 days unless set), also when no file of it was removed yet.
# Commits that leave the declared type of every existing column alone (see _keeps_types).
_TYPE_KEEPING_OPERATIONS = frozenset(
    {
        "MERGE",
        "UPDATE",
        "DELETE",
        "OPTIMIZE",
        "VACUUM START",
        "VACUUM END",
        "SET TBLPROPERTIES",
        "UNSET TBLPROPERTIES",
    }
)
TOO_OLD_MARKER = "DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION"

# Error conditions (and Java exceptions) that mean change data or an older snapshot
# really does not exist, so CHANGE_FEED_UNAVAILABLE is the right error. Any other
# failure is reported as CHANGE_FEED_READ_FAILED, which says to run again.
_MISSING_CHANGE_DATA_MARKERS = (
    "DELTA_MISSING_CHANGE_DATA",
    "DELTA_CHANGE_DATA_FILE_NOT_FOUND",
    "DELTA_CHANGE_DATA_FEED_INCOMPATIBLE",
    "DELTA_CHANGE_TABLE_FEED_DISABLED",
    "DELTA_CDC_NOT_ALLOWED_IN_THIS_VERSION",
    "DELTA_UNSUPPORTED_COLUMN_MAPPING_SCHEMA_CHANGE",
    "DELTA_STREAMING_INCOMPATIBLE_SCHEMA_CHANGE",
    "DELTA_FILE_NOT_FOUND",
    "DELTA_VERSIONS_NOT_CONTIGUOUS",
    "DELTA_CANNOT_TIME_TRAVEL",
    TOO_OLD_MARKER,
    "DELTA_LOG_FILE_NOT_FOUND",
    "FAILED_READ_FILE.FILE_NOT_EXIST",
    "PATH_NOT_FOUND",
    "FileNotFoundException",
    "VersionNotFoundException",
)

_TOO_OLD = (
    "Delta refuses to read a source version older than the source's "
    "delta.deletedFileRetentionDuration (7 days unless set); a snapshot comparison needs such a "
    "version too. Do not drop the target. Raise that property of the source above the age of the "
    "last loaded version (the time of commit handuflow.sourceVersion in the source's DESCRIBE "
    "HISTORY), with delta.logRetentionDuration at least as long in the same ALTER TABLE; for a "
    "source that another feed writes, raise that feed's vacuum_hours as well, before it runs "
    "again. Then run the load again: nothing is lost if VACUUM removed no file it needs"
)

# Error conditions of a change feed read across a schema change that Delta cannot read
# with one schema. Such a range is read in segments of one schema each (see
# _segmented_change_feed); only when that is impossible is it CHANGE_FEED_UNAVAILABLE.
_SCHEMA_INCOMPATIBLE_MARKERS = (
    "DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_DATA_SCHEMA",
    "DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_SCHEMA_CHANGE",
)

# Delta setting that lets a change feed read take its schema from versionAsOf. It only
# affects change feed reads that pass a time travel option, which only
# _change_feed_segment does, so setting it briefly never changes another read.
_CDF_TIME_TRAVEL_SCHEMA_SETTING = (
    "spark.databricks.delta.changeDataFeed.allowTimeTravelOptionsForSchema"
)

# How often a load is planned again when another run loaded the target meanwhile.
_MAX_ATTEMPTS = 3


@dataclass(slots=True)
class SourceState:
    """The source as pinned for this load."""

    version: int
    columns: list[str]
    state: TableState
    #: Whether ``version`` is the run snapshot's pin (C18), not read by this load.
    from_snapshot: bool = False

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
    #: Delta table id of the existing target (None for an initial load).
    target_table_id: str | None = None
    #: The version after which this load reads changes (incremental loads).
    start_version: int | None = None


class IncrementalLoadStrategy(LoadStrategy):
    """Base of the change-feed load types. Subclasses load staging into the target."""

    #: INCREMENTAL_CDC and SCD_TYPE_2 match on the business key; APPEND_LOAD does not.
    KEYED: bool = True

    #: Working frames this load persisted (see _cache); released after staging.
    _cached_frames: list[DataFrame]

    #: The source's history rows for the change range (see _restore_commits).
    _history: list[Row]
    _relayout_versions: list[int]

    #: The pinned source version V and (read on first use) the source's schema at V.
    _pinned_version: int | None = None
    _pinned_schema: StructType | None = None

    # ------------------------------------------------------------ sequence

    def execute(self) -> LoadResult:
        """Run the load sequence; plan again if another run loaded the target meanwhile.

        Before the target is written, and right after, the load checks that no other
        run recorded progress on the target or replaced the staging table in between
        (see ``_check_target_unchanged``, ``_owned_staging`` and
        ``_check_staging_unchanged``). If one did, nothing is recorded and the whole
        sequence starts again from step 1, at most ``_MAX_ATTEMPTS`` times; then the
        load fails with CONCURRENT_LOAD.
        """

        started_at = datetime.now()
        logger = self.configuration_context.logging.logger
        cause: TargetMoved | None = None
        for _attempt in range(_MAX_ATTEMPTS):
            try:
                try:
                    return self._execute_once(started_at)
                except CreateRaced as raced:
                    raise TargetMoved(str(raced)) from raced
            except TargetMoved as moved:
                cause = moved
                self._release_cached()
                logger.warning(
                    "Feed %s: %s while this run was loading %s; nothing was recorded, the "
                    "load is planned again.",
                    self.feed_id,
                    moved,
                    self.load_manifest.target_address.table_identifier,
                )
        raise DataFlowError(
            LoadErrors.CONCURRENT_LOAD,
            cause=cause,
            feed=self.feed_id,
            target=self.load_manifest.target_address.table_identifier,
            attempts=_MAX_ATTEMPTS,
        ) from cause

    def _execute_once(self, started_at: datetime) -> LoadResult:
        try:
            return self._run_sequence(started_at)
        finally:
            self._release_cached()

    def _cache(self, frame: DataFrame) -> DataFrame:
        """Persist a working frame that several jobs of this load read; see _release_cached."""

        cached = frame.persist(StorageLevel.MEMORY_AND_DISK)
        self._cached_frames.append(cached)
        return cached

    def _release_cached(self) -> None:
        """Unpersist the frames this load cached (once staging is written, or on failure)."""

        frames: list[DataFrame] = getattr(self, "_cached_frames", [])
        self._cached_frames = []
        for frame in frames:
            frame.unpersist()

    def _run_sequence(self, started_at: datetime) -> LoadResult:
        self._cached_frames = []
        self._history = []
        self._relayout_versions = []
        logger = self.configuration_context.logging.logger
        self.staged_commit = None
        # Asked before _strict_file_reads switches the settings off.
        self._session_skips_files = skips_files(self.spark_session)
        source = self.load_manifest.source_address
        target = self.load_manifest.target_address

        self._check_configuration()
        self._check_vacuum_retention()
        self._fence.start_attempt()
        self._fence.ensure_held()
        # After ensure_held, which may wait for another run: that run's validity times
        # must not be later than this load's.
        load_time = load_timestamp()

        # 1. Pin the source version.
        pinned = self._pin_source()
        snapshot = self._read_snapshot(pinned.version)
        business_columns = list(snapshot.columns)
        self._pinned_version = pinned.version
        self._pinned_schema = None
        self._business_columns = business_columns

        # 2. The last loaded version, from the target.
        target_state = self._describe_table(target)
        last_version = target_state.source_version if target_state is not None else None
        self._next_load_mode = self._requested_load_mode(target_state)

        # 3. Preconditions. Any failure stops the load before anything is written.
        self._check_target_ownership(target_state)
        target_state = self._finish_creation(target, target_state)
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
            if self.KEYED and self._next_load_mode is None:
                self._check_columns_loaded(target_state, last_version, business_columns)
            compare = self.KEYED and self._next_load_mode is not None
            quiet = 0.0 if last_version == pinned.version and not compare else None
            if quiet is None and self._next_load_mode is None:
                quiet = self._quiet_seconds(source, last_version, pinned.version)
            if quiet is not None:
                if quiet > RECORD_AFTER_SECONDS:
                    self._record_progress(pinned)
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
                    target_version=self._loaded_target_version(),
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
            target_table_id=target_state.table_id if target_state is not None else None,
        )

        if target_state is None:
            with self._strict_file_reads():
                change_set = self._initial_change_set(snapshot, context)
        else:
            start = self._start_version(context)
            if start is None:
                # APPEND_LOAD: an earlier attempt already appended this range.
                self._check_target_unchanged(target_state)
                self._record_progress(pinned)
                self._clear_next_load_mode()
                self._maintain(target)
                return self._result(
                    started_at,
                    mode=MODE_INCREMENTAL,
                    source_version=pinned.version,
                    target_version=self._loaded_target_version(),
                )
            context.start_version = start
            with self._strict_file_reads():
                change_set = self._incremental_change_set(snapshot, start, context)

        # 5. Write the staging table. Only this run's rows are read back from it.
        staged = self._owned_staging(self._write_staging(change_set.frame), context.load_time)
        self._release_cached()
        partitions = list(self.load_manifest.feed_specs.partition_columns)
        if target_state is not None:
            partitions += target_state.partition_columns
        self._check_partition_values(staged, partitions)

        # 6. Load the target from staging, in one commit.
        self._target_prep()
        if target_state is None:
            counts = self._from_staging(lambda: self._create_target(staged, context, pinned))
            self._finish_creation(target, self._describe_table(target))
        else:
            self._check_target_unchanged(target_state)
            self._check_before_target_write(context)
            self._enable_required_features(staged.schema)
            self._enable_column_mapping(target.table_identifier, staged.schema)
            self._widen_text_columns(context)
            counts = self._from_staging(lambda: self._load_target(staged, context))
            self._check_staging_unchanged()
            self._check_progress_unchanged(target_state, pinned)
            # 7. Record progress. (The initial load records it in the creating commit.)
            self._record_progress(pinned)
            self._clear_next_load_mode()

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
            target_version=self._loaded_target_version(),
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

    def _check_before_target_write(self, context: LoadContext) -> None:
        """Checks of an incremental load that must pass before any commit to the target."""

        return None

    def _start_version(self, context: LoadContext) -> int | None:
        """The version after which changes are read; None when there is nothing to load."""

        if context.last_version is None:
            raise RuntimeError("incremental step without a last loaded version")
        return context.last_version

    def _current_target_rows(self) -> DataFrame:
        """The target rows that hold the current state of each key (keyed load types)."""

        return self.spark_session.table(self.load_manifest.target_address.table_identifier)

    # ------------------------------------------------- overlapping runs

    def _check_target_unchanged(self, planned: TableState) -> None:
        """Plan again when another run recorded progress since this load read the target.

        This catches a run that overlaps this one (a scheduler overrun or a retry
        started while the first attempt is still alive) before this run writes the
        target from a plan that is no longer current.
        """

        current = self._describe_table(self.load_manifest.target_address)
        if current is None:
            raise TargetMoved("the target was dropped")
        if current.table_id != planned.table_id:
            raise TargetMoved("the target was recreated")
        if current.source_version != planned.source_version:
            raise TargetMoved(
                f"another run recorded {SOURCE_VERSION_PROPERTY} = {current.source_version} "
                f"(this run planned from {planned.source_version})"
            )

    def _check_progress_unchanged(self, planned: TableState, pinned: SourceState) -> None:
        """After the target commit: plan again if another run recorded progress meanwhile.

        This run's commit may then have overwritten changes the other run loaded, so
        handuflow.sourceVersion is lowered to the smaller of the two versions before
        planning again: the next attempt re-applies the range, which is safe for every
        load type (see "Re-runs" in docs/load-types.md), and nothing stays lost.
        """

        current = self._describe_table(self.load_manifest.target_address)
        if current is None or current.table_id != planned.table_id:
            raise TargetMoved("the target was dropped or recreated")
        if current.source_version == planned.source_version:
            return
        recorded = current.source_version
        lowered = pinned.version if recorded is None else min(recorded, pinned.version)
        if lowered != recorded:
            self._set_table_property(
                self.load_manifest.target_address, SOURCE_VERSION_PROPERTY, str(lowered)
            )
        raise TargetMoved(
            f"another run recorded {SOURCE_VERSION_PROPERTY} = {recorded} while this run "
            f"wrote the target ({SOURCE_VERSION_PROPERTY} is now {lowered})"
        )

    def _from_staging(self, load: Callable[[], TargetCounts]) -> TargetCounts:
        """Run a target load; a load that read another run's staging rows plans again."""

        try:
            return load()
        except HanduflowError:
            raise
        except Exception as error:
            if self._staging_replaced(error):
                raise TargetMoved("another run rewrote the staging table") from error
            raise

    # ------------------------------------------------- requested load mode

    def _requested_load_mode(self, target_state: TableState | None) -> str | None:
        """The value of handuflow.nextLoadMode on the target, if an operator set it."""

        if target_state is None:
            return None
        value = target_state.properties.get(NEXT_LOAD_MODE_PROPERTY)
        if value is None or not value.strip():
            return None
        mode = value.strip().upper()
        if mode != MODE_SNAPSHOT_COMPARISON:
            self.configuration_context.logging.logger.warning(
                "Feed %s: the target property %s = %r is not a supported value (the only "
                "value is %r); it is ignored and the change feed is read as usual.",
                self.feed_id,
                NEXT_LOAD_MODE_PROPERTY,
                value,
                MODE_SNAPSHOT_COMPARISON,
            )
            return None
        return mode

    def _clear_next_load_mode(self) -> None:
        """Remove handuflow.nextLoadMode once the load it asked for recorded its progress."""

        if getattr(self, "_next_load_mode", None) is None:
            return
        self._fence.check_unfenced("clear nextLoadMode")
        self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"ALTER TABLE {self.load_manifest.target_address.table_identifier} "
            f"UNSET TBLPROPERTIES IF EXISTS ('{NEXT_LOAD_MODE_PROPERTY}')"
        )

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
        # The run snapshot's version when the run pinned one (C18): the same on
        # every attempt, and the columns are those of that version.
        pin = snapshot_pin(self.configuration_context, self.feed_id)
        if pin is not None:
            seen = self._describe_table(source)
            check_pin_table_id(self.feed_id, pin, seen.table_id if seen is not None else None)
        # Raises SOURCE_NOT_FOUND / SOURCE_UNREADABLE.
        columns = list(
            self._read_source_table(pin_version(pin) if pin is not None else None).columns
        )
        state = self._describe_table(source)
        version = self._read_delta_version(source) if pin is None else pin_version(pin)
        if state is None or not state.is_delta or version < 0:
            raise DataFlowError(
                LoadErrors.CHANGE_FEED_NOT_ENABLED,
                feed=self.feed_id,
                source=source.table_identifier,
                reason="the source is not a Delta table",
            )
        if pin is not None:
            check_pin_table_id(self.feed_id, pin, state.table_id)
        return SourceState(
            version=version, columns=columns, state=state, from_snapshot=pin is not None
        )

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
        if not target_state.is_delta:
            # Copied handuflow.* properties do not make a table a managed Delta target.
            raise DataFlowError(
                LoadErrors.TARGET_NOT_MANAGED,
                feed=self.feed_id,
                target=target,
                reason=f"the target is not a Delta table (format {target_state.format!r})",
            )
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
            verdict = classify_progress_ahead(
                pinned_version=pinned.version,
                recorded_version=last_version,
                pinned_from_snapshot=pinned.from_snapshot,
                source_table_id_unchanged=recorded_id is None or recorded_id == pinned.table_id,
                latest_version=self._read_delta_version(self.load_manifest.source_address),
            )
            if verdict is ProgressAhead.SUPERSEDED:
                raise superseded_error(
                    feed_id=self.feed_id,
                    target=self.load_manifest.target_address.table_identifier,
                    pinned_version=pinned.version,
                    recorded_version=last_version,
                )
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

    def _check_columns_loaded(
        self, target_state: TableState, last_version: int, business_columns: list[str]
    ) -> None:
        """SCHEMA_CHANGE_INCOMPATIBLE for a column the change feed cannot bring up to date.

        The change feed holds the rows that changed after ``last_version``, so it only
        completes a column whose values up to then are in the target. That is not so for

        * a column the source already had at ``last_version`` but the target does not have
          (a field added to enforce_schema): it would stay NULL for every other row;
        * a column the target has but the last load did not supply (dropped from the
          source or from enforce_schema, and now back): the target's old values would stay.

        A target last written by a release that did not record STALE_COLUMNS_PROPERTY is
        judged by the source's columns at ``last_version``.
        """

        target = self.load_manifest.target_address.table_identifier
        in_target = {name.lower() for name in self.spark_session.table(target).columns}
        recorded = target_state.properties.get(STALE_COLUMNS_PROPERTY)
        new = [name for name in business_columns if name.lower() not in in_target]
        returned: list[str] = []
        if recorded is not None:
            stale = {str(name).lower() for name in json.loads(recorded)}
            returned = [name for name in business_columns if name.lower() in stale]
        missing: list[str] = []
        if new or recorded is None:
            try:
                before = {
                    name.lower() for name in self._read_source_schema(last_version).fieldNames()
                }
            except Exception as error:  # noqa: BLE001 - classified, never swallowed
                if new:
                    raise self._change_data_error(
                        error, reason=f"the source schema at version {last_version} is needed"
                    ) from error
                self.configuration_context.logging.logger.warning(
                    "Feed %s: the source schema at version %d cannot be read, so it is not "
                    "known whether a column of %s was dropped and added again before it.",
                    self.feed_id,
                    last_version,
                    target,
                )
                return
            missing = [name for name in new if name.lower() in before]
            if recorded is None:
                returned = [
                    name
                    for name in business_columns
                    if name.lower() in in_target and name.lower() not in before
                ]
        if not missing and not returned:
            return
        changes = [f"column {name}: in the source, but never loaded" for name in missing]
        changes += [f"column {name}: back after loads without it" for name in returned]
        raise self._columns_need_comparison(changes, last_version)

    def _columns_need_comparison(self, changes: list[str], version: int) -> DataFlowError:
        return DataFlowError(
            LoadErrors.SCHEMA_CHANGE_INCOMPATIBLE,
            feed=self.feed_id,
            source=self.load_manifest.source_address.table_identifier,
            target=self.load_manifest.target_address.table_identifier,
            changes=changes,
            source_version=version,
            recovery=(
                f"set the target table property {NEXT_LOAD_MODE_PROPERTY} = "
                f"'{MODE_SNAPSHOT_COMPARISON}' so the next run compares the source "
                "snapshot with the target"
            ),
        )

    def _stale_columns(self) -> str:
        """The value of STALE_COLUMNS_PROPERTY for the target as this load leaves it."""

        supplied = {name.lower() for name in self._business_columns}
        target = self.load_manifest.target_address.table_identifier
        return json.dumps(
            [
                name
                for name in self.spark_session.table(target).columns
                if not is_reserved_column(name) and name.lower() not in supplied
            ]
        )

    # -------------------------------------------------------- source reads

    def _read_source_schema(self, version: int) -> StructType:
        """The source's own schema at ``version`` (before enforce_schema)."""

        if version == getattr(self, "_pinned_version", None):
            return self._source_schema_at_v()
        try:
            return self._read_source_table(version).schema
        except DataFlowError as error:
            if TOO_OLD_MARKER not in error_text(error.cause or error):
                raise
            # Only the data files of that version may be gone; its schema is in the log.
            source = self.load_manifest.source_address.table_identifier
            try:
                return schema_in_log(self.spark_session, source, version)
            except DriverCommitUnavailable as unavailable:
                self.configuration_context.logging.logger.debug(
                    "Feed %s: no schema of version %d in the log (%s).",
                    self.feed_id,
                    version,
                    unavailable,
                )
            raise self._change_data_error(
                error.cause or error,
                reason=f"the source's schema at version {version} could not be read",
            ) from error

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
        """A snapshot for the comparison, aligned onto the source's schema at V.

        Every data file of the snapshot is checked to exist (with Spark's
        skip-missing-files settings off), so a partly vacuumed snapshot is
        CHANGE_FEED_UNAVAILABLE before anything is written, not a raw read error later.
        A snapshot whose commit log is gone is CHANGE_FEED_UNAVAILABLE too. The raw
        snapshot is aligned onto the schema at V (a column added since is NULL, a
        removed one is left out) before enforce_schema is applied, so an
        enforce_schema field added together with a source column loads as it does on
        the change feed path.
        """

        reason = f"the source snapshot at version {version} could not be read"
        try:
            raw = self._read_source_table(version)
            with self._strict_file_reads():
                raw.select(F.input_file_name().alias(_FILE)).distinct().count()
        except DataFlowError as error:
            if error.error in (LoadErrors.SOURCE_UNREADABLE, LoadErrors.SOURCE_NOT_FOUND):
                # The source itself was read at V; only this older version is gone.
                raise self._change_data_error(error.cause or error, reason=reason) from error
            raise
        except HanduflowError:
            raise
        except Exception as error:  # noqa: BLE001 - classified, never swallowed
            raise self._change_data_error(error, reason=reason) from error
        return self._business(raw.select(*aligned_columns(raw, self._source_schema_at_v())))

    def _source_schema_at_v(self) -> StructType:
        """The source's own schema at the pinned version V (before enforce_schema).

        Older snapshots and change feed segments with another schema are aligned onto
        it. Read on first use only (those paths are rare), then kept for the attempt.
        """

        schema: StructType | None = getattr(self, "_pinned_schema", None)
        if schema is None:
            version: int | None = getattr(self, "_pinned_version", None)
            if version is None:
                raise RuntimeError("the source schema at V is read before the source is pinned")
            schema = self._read_source_table(version).schema
            self._pinned_schema = schema
        return schema

    def _change_data_error(self, error: Exception, **context: Any) -> DataFlowError:
        """CHANGE_FEED_UNAVAILABLE when the data really is gone, else CHANGE_FEED_READ_FAILED.

        Only errors that say change data or a data file or version does not exist
        (``_MISSING_CHANGE_DATA_MARKERS``) mean CHANGE_FEED_UNAVAILABLE. Anything else,
        such as a connection reset, a storage throttle or a lost executor, may be
        transient; it is reported as the recoverable CHANGE_FEED_READ_FAILED, whose
        advice is to run again, never to drop the target.
        """

        text = error_text(error)
        missing = any(marker in text for marker in _MISSING_CHANGE_DATA_MARKERS)
        if TOO_OLD_MARKER in text:
            reason = context.get("reason")
            context["reason"] = f"{reason}: {_TOO_OLD}" if reason else _TOO_OLD
        return DataFlowError(
            LoadErrors.CHANGE_FEED_UNAVAILABLE if missing else LoadErrors.CHANGE_FEED_READ_FAILED,
            cause=error,
            feed=self.feed_id,
            source=self.load_manifest.source_address.table_identifier,
            **context,
        )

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
        return self._business_changes(frame)

    def _business_changes(self, raw: DataFrame) -> DataFrame:
        """Change rows with their business columns, change type and version, and whether the
        feed may have altered them (``ALTERED``, ``ALTERED_KEY``, ``IMAGE``)."""

        # Asked of the raw values: a cast of enforce_schema could hide an altered one.
        enforce_schema = self.load_manifest.feed_specs.enforce_schema
        fields = self._used_fields(raw.schema)
        key = {name.lower() for name in self.business_key_columns}
        key_fields = [field_ for field_ in fields if field_.name.lower() in key]
        altered, imaged = (ALTERED_KEY, key_fields) if self.KEYED else (ALTERED, fields)
        flagged = (
            raw.withColumn(
                ALTERED, any_altered([(col(field_.name), field_.dataType) for field_ in fields])
            )
            .withColumn(
                ALTERED_KEY,
                any_altered([(col(field_.name), field_.dataType) for field_ in key_fields]),
            )
            .withColumn(
                IMAGE,
                F.when(
                    F.col(altered),
                    feed_image_hash([(field_.name, field_.dataType) for field_ in imaged]),
                ),
            )
        )
        flags = (CHANGE_TYPE, COMMIT_VERSION, ALTERED, ALTERED_KEY, IMAGE)
        if enforce_schema is not None:
            return self._business(flagged, keep=flags)
        return flagged.select(*[col(field_.name) for field_ in fields], *flags)

    def _used_fields(self, schema: StructType) -> list[StructField]:
        """The source columns the feed loads: all, or those enforce_schema names."""

        enforce_schema = self.load_manifest.feed_specs.enforce_schema
        used = {field_.name.lower() for field_ in enforce_schema.fields} if enforce_schema else None
        return [
            field_
            for field_ in schema.fields
            if field_.name.lower() not in CHANGE_FEED_COLUMNS
            and (used is None or field_.name.lower() in used)
        ]

    def _range_history(self, start: int, end: int) -> list[Row]:
        """The source's history rows for versions start..end.

        Only the commits from ``start`` to the source's latest version are read
        (``DeltaTable.history(n)`` returns the latest n commits), so the work does not
        grow with the source's whole retained history. CHANGE_FEED_UNAVAILABLE when the
        history no longer holds every version of the range.
        """

        source = self.load_manifest.source_address
        table = DeltaTable.forName(self.spark_session, source.table_identifier)
        rows: list[Row] = []
        for _attempt in range(5):
            latest = max(self._read_delta_version(source), end)
            limit = latest - start + 1
            rows = (
                table.history(limit)
                .select("version", "operation", "operationParameters", "userMetadata")
                .collect()
            )
            oldest = min((int(row["version"]) for row in rows), default=start)
            if len(rows) < limit or oldest <= start:
                break
            # The source committed again between the two reads: read once more.
        in_range = [row for row in rows if start <= int(row["version"]) <= end]
        versions = {int(row["version"]) for row in in_range}
        missing = sorted(set(range(start, end + 1)) - versions)
        if missing:
            raise DataFlowError(
                LoadErrors.CHANGE_FEED_UNAVAILABLE,
                feed=self.feed_id,
                source=source.table_identifier,
                reason="the source's history no longer holds these versions",
                missing_versions=_version_ranges(missing),
            )
        return sorted(in_range, key=lambda row: int(row["version"]))

    def _restore_commits(self, start: int, end: int) -> list[int]:
        """The RESTORE commits in versions start..end.

        CHANGE_FEED_UNAVAILABLE when the source's history no longer holds every
        version of the range. The range's history is kept for the schema checks of
        the change feed (renamed and dropped columns).
        """

        self._history = self._range_history(start, end)
        return [int(row["version"]) for row in self._history if row["operation"] == "RESTORE"]

    def _commits_in_force(self, start: int, end: int) -> set[int] | None:
        """The commits that made the rows at ``end`` out of those at ``start``.

        A RESTORE takes back every commit after the version it restores. None when the rows
        cannot be followed back to ``start``, and for the keyed load types: they compare
        snapshots, which gives the same result for them.
        """

        return None

    def _probe_change_feed(self, start: int, end: int) -> tuple[DataFrame, list[Any]]:
        """Return the change feed for start..end, and its rows per commit and change type.

        The probe reads the whole change feed once. When Delta cannot read the range
        with one schema (a column was removed or renamed, or the source was
        overwritten with a new schema, after an earlier commit of the range), the
        range is read in segments of one schema each (``_segmented_change_feed``). A
        failure because the change data does not exist (vacuumed, recorded before the
        change feed was enabled) is CHANGE_FEED_UNAVAILABLE; any other failure is
        CHANGE_FEED_READ_FAILED (see ``_change_data_error``).

        When the session skips missing or corrupt files, the change rows are read with
        that switched off and kept (persisted) for the rest of the load, so change
        data that is gone is never silently skipped.
        """

        pin = self._session_skips_files
        with self._strict_file_reads():
            try:
                changes = self._pin_rows(self._read_change_feed(start, end), pin)
                return changes, self._probe_rows(changes)
            except HanduflowError:
                raise
            except Exception as error:  # noqa: BLE001 - classified, never swallowed
                if not is_schema_incompatible(error):
                    raise self._change_data_error(error, versions=f"{start}..{end}") from error
                first_error = error
            try:
                changes = self._pin_rows(
                    self._segmented_change_feed([(start, end)], first_error), pin
                )
                return changes, self._probe_rows(changes)
            except HanduflowError:
                raise
            except Exception as error:  # noqa: BLE001 - classified, never swallowed
                raise self._change_data_error(error, versions=f"{start}..{end}") from error

    def _probe_change_feed_ranges(
        self, ranges: list[tuple[int, int]]
    ) -> tuple[DataFrame, list[Any]]:
        """``_probe_change_feed`` for several ranges of commits, without those between them.

        The commits between are not read at all: one that a RESTORE took back may have had
        another schema or partitioning, or its change data may be gone.
        """

        versions = ", ".join(f"{first}..{last}" for first, last in ranges)
        with self._strict_file_reads():
            try:
                frame = self._segmented_change_feed(
                    ranges, RuntimeError("Delta cannot read the change feed of one version")
                )
                changes = self._pin_rows(frame, self._session_skips_files)
                return changes, self._probe_rows(changes)
            except HanduflowError:
                raise
            except Exception as error:  # noqa: BLE001 - classified, never swallowed
                raise self._change_data_error(error, versions=versions) from error

    def _pin_rows(self, frame: DataFrame, pin: bool) -> DataFrame:
        """With ``pin`` (the session skips files), persist and materialize the change rows.

        Called inside ``_strict_file_reads``: the rows are read with file skipping off
        and every later job of this load reads the persisted rows (released with the
        other working frames after staging), never the files again.
        """

        if not pin:
            return frame
        pinned = self._cache(frame)
        pinned.count()
        return pinned

    def _probe_rows(self, changes: DataFrame) -> list[Any]:
        null_key = F.lit(False)
        for name in self.business_key_columns:
            null_key = null_key | col(name).isNull()
        return (
            changes.groupBy(COMMIT_VERSION, CHANGE_TYPE)
            .agg(
                F.count(F.lit(1)).alias("rows"),
                F.sum(F.when(null_key, 1).otherwise(0)).alias("null_keys"),
                F.sum(F.when(F.col(ALTERED), 1).otherwise(0)).alias("altered"),
                F.sum(F.when(F.col(ALTERED_KEY), 1).otherwise(0)).alias("altered_keys"),
            )
            .collect()
        )

    # ------------------------------------------- change feed schema changes

    def _segmented_change_feed(self, ranges: list[tuple[int, int]], error: Exception) -> DataFrame:
        """The change feed for the ranges of commits read in segments with one schema each.

        Delta reads a change feed range with one schema and refuses a range across a
        non-additive schema change. Each segment here starts at a schema change (found
        by bisection: whether a range ending at ``b`` reads is monotonic in its start)
        and is read with its own schema. Every segment is then aligned onto the
        source's schema at V: a column renamed later in the range takes its new name,
        a column removed later is left out (so it is NULL in the target for these
        rows: "Rows loaded after the removal have NULL there"), and a column added
        later is NULL. A column whose type differs from its type at V is
        SCHEMA_CHANGE_INCOMPATIBLE: its values are never cast silently.
        """

        segments: list[tuple[int, int, DataFrame]] = []
        boundaries: list[int] = []
        for start, end in ranges:
            found = self._change_feed_segments(start, end, error)
            boundaries += [first for first, _last, _frame in found[1:]]
            segments += found
        self._check_segments(boundaries)
        target_schema = self._source_schema_at_v()
        renames = self._renames()
        aligned = [
            self._align_segment(frame, last, target_schema, renames)
            for _first, last, frame in segments
        ]
        if boundaries:
            self.configuration_context.logging.logger.warning(
                "Feed %s: the source schema changed within versions %d..%d, so the change feed "
                "is read in %d segments with one schema each: %s.",
                self.feed_id,
                ranges[0][0],
                ranges[-1][1],
                len(segments),
                ", ".join(f"{first}..{last}" for first, last, _frame in segments),
            )
        union = reduce(lambda left, right: left.unionByName(right), aligned)
        return self._business_changes(union)

    def _relayouts(self, source_version: int) -> dict[int, set[str]]:
        """Commits of the range that changed the source's partitioning, each with the
        partition columns (lower case) before and after it.

        Delta before 4.5 reads the commits before such a one with the partitioning after it,
        and returns NULL for the partition columns without an error. So the range is split
        there, and the parts before it are read as of their own last version. Only an
        overwrite, a replaced or a cloned table can change the partitioning. One whose
        partitioning cannot be told counts as a change: a split is always correct.
        """

        found: dict[int, set[str]] = {}
        for row in self._history:
            version, operation = int(row["version"]), str(row["operation"] or "").upper()
            mode = str((row["operationParameters"] or {}).get("mode") or "").upper()
            if mode != "OVERWRITE" and "REPLACE" not in operation and "CLONE" not in operation:
                continue
            before = self._partitioning_at(version - 1)
            after = self._partitioning_at(version)
            if before is None or after is None or before != after:
                found[version] = {name.lower() for name in [*(before or []), *(after or [])]}
        self._relayout_versions = sorted(found)
        newest = self._version_with_another_partitioning(source_version)
        if newest is not None:
            self._relayout_versions.append(newest)
        return found

    def _version_with_another_partitioning(self, source_version: int) -> int | None:
        """The source's latest version if its partitioning is not that of ``source_version``.

        Another writer can change it while this load runs; Delta before 4.5 then reads the
        whole range with the new one, as described in ``_relayouts``.
        """

        latest = self._read_delta_version(self.load_manifest.source_address)
        if latest <= source_version:
            return None
        pinned, now = self._partitioning_at(source_version), self._partitioning_at(latest)
        return latest if pinned is None or now is None or pinned != now else None

    def _partitioning_at(self, version: int) -> list[str] | None:
        """The source's partition columns at ``version``, whatever its age; None if unknown."""

        try:
            return partition_columns(self._read_source_table(version))
        except DataFlowError:
            source = self.load_manifest.source_address.table_identifier
            try:
                return partitioning_in_log(self.spark_session, source, version)
            except DriverCommitUnavailable:
                return None

    def _check_layout(self) -> None:
        """Refuse commits of the range whose rows cannot be told from new ones (APPEND_LOAD)."""

    def _check_segments(self, boundaries: list[int]) -> None:
        """Refuse commits the change feed was split at. Keyed loads converge on any of them."""

    def _change_feed_segments(
        self, start: int, end: int, error: Exception
    ) -> list[tuple[int, int, DataFrame]]:
        """(first, last, raw change feed) per segment of one schema, in version order."""

        segments: list[tuple[int, int, DataFrame]] = []
        last = end
        while last >= start:
            whole = self._change_feed_segment(start, last)
            if whole is not None:
                segments.append((start, last, whole))
                break
            # The smallest first version (> start) whose range up to ``last`` reads.
            readable = self._change_feed_segment(last, last)
            if readable is None:
                raise self._change_data_error(error, versions=f"{start}..{end}") from error
            low, high = start + 1, last
            while low < high:
                middle = (low + high) // 2
                frame = self._change_feed_segment(middle, last)
                if frame is not None:
                    high, readable = middle, frame
                else:
                    low = middle + 1
            segments.append((high, last, readable))
            last = high - 1
        return sorted(segments, key=lambda segment: segment[0])

    def _change_feed_segment(self, first: int, last: int) -> DataFrame | None:
        """The raw change feed for first..last if Delta reads it with one schema, else None.

        A column-mapping source is read with the schema at ``last`` (Delta's default
        for such tables); any other source with the schema of ``versionAsOf last``.
        """

        source = self.load_manifest.source_address.table_identifier
        # Before a new partitioning only the read as of ``last`` is right (see _relayouts).
        pinned_first = any(version > last for version in self._relayout_versions)
        for time_travel in (pinned_first, not pinned_first):
            reader = (
                self.spark_session.read.format("delta")
                .option("readChangeFeed", "true")
                .option("startingVersion", first)
                .option("endingVersion", last)
            )
            try:
                if time_travel:
                    with self._session_settings({_CDF_TIME_TRAVEL_SCHEMA_SETTING: "true"}):
                        frame = reader.option("versionAsOf", last).table(source)
                else:
                    frame = reader.table(source)
                # Planning the read runs Delta's schema check; one row is read.
                frame.limit(1).collect()
                return frame
            except Exception as error:  # noqa: BLE001 - classified, never swallowed
                text = error_text(error)
                if is_schema_incompatible(error) or (
                    time_travel and "DELTA_ILLEGAL_OPTION" in text
                ):
                    continue
                raise self._change_data_error(error, versions=f"{first}..{last}") from error
        return None

    def _renames(self) -> list[tuple[int, str, str]]:
        """(version, old name, new name) of the top-level column renames in the range."""

        renames: list[tuple[int, str, str]] = []
        for row in getattr(self, "_history", []):
            if row["operation"] != "RENAME COLUMN":
                continue
            parameters = row["operationParameters"] or {}
            old, new = parameters.get("oldColumnPath"), parameters.get("newColumnPath")
            old_name, new_name = _top_level_name(old), _top_level_name(new)
            if old_name is not None and new_name is not None:
                renames.append((int(row["version"]), old_name, new_name))
        return renames

    def _align_segment(
        self,
        frame: DataFrame,
        last: int,
        schema: StructType,
        renames: list[tuple[int, str, str]],
    ) -> DataFrame:
        """A raw segment projected onto ``schema`` (the source at V) plus the change columns."""

        renamed: dict[str, str] = {}
        for name in frame.columns:
            if name.lower() in CHANGE_FEED_COLUMNS:
                continue
            current = name
            for version, old, new in renames:
                if version > last and current.lower() == old.lower():
                    current = new
            renamed[current.lower()] = name
        source_types = {field_.name: field_.dataType for field_ in frame.schema.fields}
        changed = {
            field_.name: f"{source_types[renamed[field_.name.lower()]].simpleString()} -> "
            f"{field_.dataType.simpleString()}"
            for field_ in schema.fields
            if field_.name.lower() in renamed
            and source_types[renamed[field_.name.lower()]].simpleString()
            != field_.dataType.simpleString()
        }
        if changed:
            raise DataFlowError(
                LoadErrors.SCHEMA_CHANGE_INCOMPATIBLE,
                feed=self.feed_id,
                source=self.load_manifest.source_address.table_identifier,
                columns=changed,
                reason=f"the type of a column changed within the change range (up to {last})",
            )
        columns: list[Column] = []
        for field_ in schema.fields:
            raw_name = renamed.get(field_.name.lower())
            value = col(raw_name) if raw_name is not None else F.lit(None).cast(field_.dataType)
            columns.append(value.alias(field_.name))
        return frame.select(*columns, col(CHANGE_TYPE), col(COMMIT_VERSION))

    def _check_column_identity(self, start: int, end: int) -> None:
        """SCHEMA_CHANGE_INCOMPATIBLE for a rename, or a drop and re-add, in the range (keyed).

        Through Delta column mapping a renamed column keeps the values of every row,
        and a column dropped and added again under the same name is NULL for every
        row, but the change feed only holds the rows that changed. Loading it would
        leave the target's column NULL (rename) or stale (drop and re-add) for every
        other key, so INCREMENTAL_CDC and SCD_TYPE_2 refuse before anything is
        written; a snapshot comparison (handuflow.nextLoadMode) loads it correctly. The
        same holds for a field inside a struct, array or map.
        """

        changes: list[str] = []
        for row in getattr(self, "_history", []):
            operation = row["operation"]
            parameters = row["operationParameters"] or {}
            version = int(row["version"])
            if operation == "RENAME COLUMN":
                changes.append(
                    f"version {version}: column {parameters.get('oldColumnPath')} renamed to "
                    f"{parameters.get('newColumnPath')}"
                )
            elif operation in ("DROP COLUMN", "DROP COLUMNS"):
                at_v = _column_paths(self._source_schema_at_v())
                readded = [
                    path for path in _json_names(parameters.get("columns")) if path.lower() in at_v
                ]
                if readded:
                    changes.append(
                        f"version {version}: column(s) {readded} dropped and added again"
                    )
            elif operation == "REPLACE COLUMNS":
                # The history names no dropped column here, so the schemas are compared.
                gone = (
                    _column_paths(self._read_source_schema(start))
                    & _column_paths(self._source_schema_at_v())
                ) - _column_paths(self._read_source_schema(version))
                if gone:
                    changes.append(
                        f"version {version}: column(s) {sorted(gone)} dropped and added again"
                    )
        if changes:
            raise self._columns_need_comparison(changes, end)

    def _check_padded_columns(self, start: int, end: int) -> None:
        """SCHEMA_CHANGE_INCOMPATIBLE when a CHAR(n) source column stopped being one (keyed).

        Spark pads the values of a CHAR(n) column with blanks when it reads them, so the
        target holds padded values. As VARCHAR or STRING the source reads without them:
        every row changed, but the change feed holds none of that. A changed key would not
        find its row in the target, which would keep the old one next to the new one.
        """

        # Read only when a commit may have changed a type, and just before it: Delta refuses
        # to read a version older than delta.deletedFileRetentionDuration, and the last loaded
        # one is that old when the source changes rarely.
        suspects = [int(row["version"]) for row in self._history if not _keeps_types(row)]
        if not suspects:
            return
        before = _text_types(self._read_source_schema(max(start, min(suspects) - 1)))
        now = _text_types(self._read_source_schema(end))
        changed = [
            f"column {name}: {declared[0].upper()}({declared[1]}) became "
            f"{'STRING' if now[name] is None else 'VARCHAR'}, so its values lost their padding"
            for name, declared in before.items()
            if declared is not None
            and declared[0] == "char"
            and name in now
            and (now[name] or ("string", 0))[0] != "char"
        ]
        if changed:
            raise self._columns_need_comparison(changed, end)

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
        if getattr(self, "_next_load_mode", None) == MODE_SNAPSHOT_COMPARISON:
            self.configuration_context.logging.logger.warning(
                "Feed %s: the target property %s asks for a snapshot comparison, so the "
                "changes in versions %d..%d are worked out by comparing source snapshots "
                "instead of reading the change feed.",
                self.feed_id,
                NEXT_LOAD_MODE_PROPERTY,
                start + 1,
                context.source_version,
            )
            old = self._read_old_snapshot(start)
            return self._snapshot_change_set(snapshot, old, context)
        restores = self._restore_commits(start + 1, context.source_version)
        in_force = self._commits_in_force(start, context.source_version) if restores else None
        ranges: list[tuple[int, int]] = []
        if in_force:
            ranges = _contiguous(in_force)
            self.configuration_context.logging.logger.info(
                "Feed %s: the source has RESTORE commits %s in versions %d..%d; the commits they "
                "took back are left out: the changes of versions %s are loaded.",
                self.feed_id,
                restores,
                start + 1,
                context.source_version,
                _version_ranges(sorted(in_force)),
            )
            self._history = [row for row in self._history if int(row["version"]) in in_force]
            start = min(in_force) - 1
        elif restores:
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

        if self.KEYED:
            self._check_column_identity(start, context.source_version)
            self._check_padded_columns(start, context.source_version)
        self._check_layout()
        relayouts = self._relayouts(context.source_version)
        keys = {name.lower() for name in self.business_key_columns}
        if any(keys & columns for columns in relayouts.values()):
            self.configuration_context.logging.logger.warning(
                "Feed %s: source commits %s changed the partitioning by a key column, so the "
                "change feed can miss the keys they deleted; the changes are worked out by "
                "comparing the source snapshots at versions %d and %d instead.",
                self.feed_id,
                sorted(relayouts),
                start,
                context.source_version,
            )
            old = self._read_old_snapshot(start)
            return self._snapshot_change_set(snapshot, old, context)
        if self._relayout_versions:
            ranges = _split_before(ranges or [(start + 1, context.source_version)], relayouts)
        if ranges:  # also a single one: a RESTORE at its end took back the commits after it
            changes, probe = self._probe_change_feed_ranges(ranges)
        else:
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
        duplicate = _first_duplicate(snapshot, key)
        if duplicate is not None:
            raise DataFlowError(
                LoadErrors.DUPLICATE_KEY,
                feed=self.feed_id,
                key=key,
                value=_key_value(duplicate, key),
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

        compared: ChangeSet | None = None
        if any(row["altered_keys"] for row in probe):
            compared = self._compare_altered_keys(changes, context)
            if compared.mode != MODE_INCREMENTAL:
                return ChangeSet(compared.frame, rows_read + compared.rows_read, compared.mode)
            changes = changes.where(~F.col(ALTERED_KEY))
            rows_read += compared.rows_read

        # Several checks and the staging write read the change rows: read them once.
        flagged = self._cache(
            changes.withColumn(_IS_UPSERT, F.col(CHANGE_TYPE).isin(INSERT, UPDATE_POSTIMAGE))
        )
        duplicate = _first_duplicate(flagged.where(F.col(_IS_UPSERT)), [*key, COMMIT_VERSION])
        if duplicate is not None:
            raise DataFlowError(
                LoadErrors.DUPLICATE_KEY,
                feed=self.feed_id,
                key=key,
                value=_key_value(duplicate, key),
                commit_version=int(duplicate[COMMIT_VERSION]),
            )

        # Within a commit an insert/postimage makes an upsert, otherwise a delete;
        # across commits the highest commit version wins.
        latest = Window.partitionBy(*[col(name) for name in key]).orderBy(
            F.col(COMMIT_VERSION).desc(), F.col(_IS_UPSERT).desc()
        )
        reduced = (
            flagged.withColumn(_RANK, F.row_number().over(latest))
            .where(F.col(_RANK) == 1)
            .drop(_RANK)
        )
        altered = any(row["altered"] for row in probe)
        reduced = self._resolve_ambiguous_keys(flagged, reduced, context, altered)
        recomputed = self._recomputed_hashes(
            reduced.select(*[col(name) for name in context.business_columns]).schema,
            keys=reduced.where(F.col(_IS_UPSERT)).select(*[col(name) for name in key]),
        )
        if recomputed is not None:
            upserts = reduced.where(F.col(_IS_UPSERT))
            changed = upserts.withColumn(
                _COMPARE_HASH, row_hash(context.business_columns, upserts.schema)
            ).join(recomputed, on=[*key, _COMPARE_HASH], how="left_anti")
            reduced = changed.drop(_COMPARE_HASH).unionByName(
                reduced.where(~F.col(_IS_UPSERT)).select(*[col(name) for name in upserts.columns])
            )
        frame = self._stage_frame(reduced, context, F.col(COMMIT_VERSION), F.col(_IS_UPSERT))
        if compared is not None:
            frame = frame.unionByName(compared.frame)
        return ChangeSet(frame=frame, rows_read=rows_read, mode=MODE_INCREMENTAL)

    def _compare_altered_keys(self, changes: DataFrame, context: LoadContext) -> ChangeSet:
        """The changes of the keys whose value the feed may have altered.

        Two different keys can look the same in the feed, so their changes cannot be told
        apart there. Every key that looks like one of them, in the source at ``V`` or in
        the target, is compared between the two instead (mode INCREMENTAL). When
        enforce_schema changes the type of a key column, the target's keys cannot be
        matched like that and all rows are compared (mode SNAPSHOT_COMPARISON).
        """

        self.configuration_context.logging.logger.info(
            "Feed %s: the change feed holds key values that Delta may have altered (text that "
            "is not valid UTF-8, a timestamp before 1900 or a date in October 1582); these keys "
            "are compared between the source at version %d and the target.",
            self.feed_id,
            context.source_version,
        )
        raw = self._read_source_table(context.source_version)
        target = self._current_target_rows()
        key = {name.lower() for name in self.business_key_columns}

        def key_types(schema: StructType) -> dict[str, str]:
            return {
                field_.name.lower(): field_.dataType.simpleString()
                for field_ in schema.fields
                if field_.name.lower() in key
            }

        if key_types(raw.schema) != key_types(target.schema):
            return self._snapshot_change_set(
                self._read_snapshot(context.source_version), None, context
            )
        images = self._cache(changes.where(F.col(ALTERED_KEY)).select(IMAGE).distinct())
        # Sent to every task only while that is small: the hint has no limit of its own.
        few = images if images.count() > _BROADCAST_IMAGES else F.broadcast(images)
        flagged = self._business_changes(
            raw.withColumn(CHANGE_TYPE, F.lit(INSERT)).withColumn(COMMIT_VERSION, F.lit(0))
        )
        snapshot = (
            flagged.where(F.col(ALTERED_KEY))
            .join(few, on=IMAGE, how="left_semi")
            .select(*[col(name) for name in context.business_columns])
        )
        fields = [field_ for field_ in target.schema.fields if field_.name.lower() in key]
        current = (
            target.where(any_altered([(col(field_.name), field_.dataType) for field_ in fields]))
            .withColumn(
                IMAGE, feed_image_hash([(field_.name, field_.dataType) for field_ in fields])
            )
            .join(few, on=IMAGE, how="left_semi")
            .drop(IMAGE)
        )
        compared = self._compare_with_target(self._cache(snapshot), None, context, current)
        return ChangeSet(compared.frame, compared.rows_read, MODE_INCREMENTAL)

    def _resolve_ambiguous_keys(
        self, flagged: DataFrame, reduced: DataFrame, context: LoadContext, altered: bool = False
    ) -> DataFrame:
        """Take the final state of keys the change feed cannot give from the source at V.

        "The highest commit wins" is only right while the key is unique in the source
        at every commit of the range. Per key, each commit adds one row per insert or
        postimage and removes one per delete or preimage. Starting from the key's rows
        at ``L`` (one if the target holds it, else none), the running count must stay
        at 0 or 1; a key whose count leaves that range was held twice at some commit
        (it was inserted while it existed, or another row was moved onto it), or the
        feed does not agree with the target. For those keys only, the change is taken
        from the source snapshot
        at ``V`` instead: present once at V is an upsert of that row, absent is a
        delete, and present more than once is DUPLICATE_KEY, as for an initial load.

        With ``altered`` the feed holds values it may have altered (``feed_values``): the
        keys whose last change has one take their row from the snapshot at ``V`` too.
        """

        key = self.business_key_columns
        net = F.when(F.col(_IS_UPSERT), F.lit(1)).otherwise(F.lit(-1))
        running = (
            Window.partitionBy(*[col(name) for name in key])
            .orderBy(F.col(COMMIT_VERSION))
            .rowsBetween(Window.unboundedPreceding, Window.currentRow)
        )
        # Whether the key existed at L: the target holds the source at L.
        # Only the changed keys matter: the rest of the target's keys are not shuffled.
        at_l = (
            self._current_target_rows()
            .select(*[col(name) for name in key])
            .join(flagged.select(*[col(name) for name in key]).distinct(), on=key, how="left_semi")
            .distinct()
            .withColumn(_AT_L, F.lit(1))
        )
        ambiguous = (
            flagged.groupBy(*[col(name) for name in key], F.col(COMMIT_VERSION))
            .agg(F.sum(net).alias(_NET))
            .withColumn(_RUNNING, F.sum(F.col(_NET)).over(running))
            .groupBy(*[col(name) for name in key])
            .agg(F.max(_RUNNING).alias(_RUNNING), F.min(_RUNNING).alias(_NET))
            .join(at_l, on=key, how="left")
            .withColumn(_AT_L, F.coalesce(F.col(_AT_L), F.lit(0)))
            .where((F.col(_AT_L) + F.col(_RUNNING) > 1) | (F.col(_AT_L) + F.col(_NET) < 0))
            .select(*[col(name) for name in key])
        )
        if altered:
            ambiguous = ambiguous.unionByName(
                reduced.where(F.col(ALTERED) & F.col(_IS_UPSERT)).select(
                    *[col(name) for name in key]
                )
            ).distinct()
        if not ambiguous.limit(1).collect():
            return reduced

        at_v = self._cache(
            self._read_snapshot(context.source_version).join(ambiguous, on=key, how="left_semi")
        )
        duplicate = _first_duplicate(at_v, key)
        if duplicate is not None:
            raise DataFlowError(
                LoadErrors.DUPLICATE_KEY,
                feed=self.feed_id,
                key=key,
                value=_key_value(duplicate, key),
                source_version=context.source_version,
            )

        # One pass over the reduced changes (no union, so the change set keeps the
        # partitioning of the reduction): an ambiguous key takes its values and its
        # upsert/delete from the snapshot at V; every other key keeps its last change.
        values = [name for name in context.business_columns if name not in key]
        at_v_values = at_v.select(
            *[col(name) for name in key],
            *[col(name).alias(f"{_AT_V}{index}") for index, name in enumerate(values)],
            F.lit(True).alias(_AT_V),
        )
        joined = reduced.join(
            ambiguous.withColumn(_AMBIGUOUS, F.lit(True)), on=key, how="left"
        ).join(at_v_values, on=key, how="left")
        is_ambiguous = F.coalesce(F.col(_AMBIGUOUS), F.lit(False))
        from_v = is_ambiguous & F.col(_AT_V).isNotNull()
        return joined.select(
            *[col(name) for name in key],
            *[
                F.when(from_v, F.col(f"{_AT_V}{index}")).otherwise(col(name)).alias(name)
                for index, name in enumerate(values)
            ],
            F.col(COMMIT_VERSION),
            F.when(is_ambiguous, F.col(_AT_V).isNotNull())
            .otherwise(F.col(_IS_UPSERT))
            .alias(_IS_UPSERT),
        )

    def _snapshot_change_set(
        self, snapshot: DataFrame, old: DataFrame | None, context: LoadContext
    ) -> ChangeSet:
        """Compare the snapshot at V with the target's current rows (keyed load types)."""

        return self._compare_with_target(snapshot, old, context, self._current_target_rows())

    def _compare_with_target(
        self,
        snapshot: DataFrame,
        old: DataFrame | None,
        context: LoadContext,
        current: DataFrame,
    ) -> ChangeSet:
        """The changes that make ``current``, rows of the target, equal to ``snapshot``.

        The comparison is on the key and the row hash, against what the target holds
        now rather than against the source snapshot at L: after a run that stopped
        between its target commit and recording progress, the target is already past
        L, and only the target itself shows that. The snapshot at L must still be
        readable (CHANGE_FEED_UNAVAILABLE otherwise) and counts towards records_read; it is
        None when the change feed was read in full and only its key values are in doubt.
        Then ``snapshot`` and ``current`` are the rows of just those keys, most of which
        may not have changed at all: a row that holds the snapshot's values is left alone,
        also when it still has a value in a column the source has dropped.
        """

        key = self.business_key_columns
        missing = [name for name in key if old is not None and name not in old.columns]
        if missing:
            raise DataFlowError(
                LoadErrors.KEY_COLUMN_MISSING,
                feed=self.feed_id,
                key=key,
                missing=missing,
                reason="missing from the older source snapshot",
            )
        self._check_snapshot_keys(snapshot, context.source_version)
        rows_read = snapshot.count() + (old.count() if old is not None else 0)

        new_hashed = snapshot.withColumn(
            _COMPARE_HASH, row_hash(list(snapshot.columns), snapshot.schema)
        )
        keys = [col(name) for name in key]
        same = current.select(*keys, col(ROW_HASH_COLUMN).alias(_COMPARE_HASH))
        recomputed = (
            self._recomputed_hashes(snapshot.schema)
            if old is not None
            else self._hashes_of_values(current, snapshot.schema)
        )
        if recomputed is not None:
            same = same.unionByName(recomputed)
        upserts = new_hashed.join(same, on=[*key, _COMPARE_HASH], how="left_anti").drop(
            _COMPARE_HASH
        )
        deletes = (
            current.join(snapshot.select(*[col(name) for name in key]), on=key, how="left_anti")
            .dropDuplicates(key)
            .select(*aligned_columns(current, snapshot.schema))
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

    def _recomputed_hashes(
        self, schema: StructType, keys: DataFrame | None = None
    ) -> DataFrame | None:
        """Key and row hash of the target's current rows, worked out from their values.

        Releases up to 1.0.1 hashed a map in its stored order and a VARIANT without the
        types it holds, so the hash recorded in the target can differ from today's although
        the row holds the same values. That is not a change. ``keys`` limits the rows to
        those keys. None when the recorded hashes are enough: without such a column. Rows
        with a value in a column that ``schema`` does not have are left out: that value is
        part of the recorded hash. A column the source added is NULL in the target, which
        no hash shows.
        """

        current = self._current_target_rows()
        business = {name.lower() for name in current.columns if not is_reserved_column(name)}
        if not any(
            kind in field_.dataType.simpleString()
            for field_ in schema.fields
            for kind in ("map<", "variant")
        ):
            return None
        # The recorded hash of a row with a value in a dropped column has that value in it.
        dropped = business - {name.lower() for name in schema.fieldNames()}
        for name in current.columns:
            if name.lower() in dropped:
                current = current.where(col(name).isNull())
        if keys is not None:
            current = current.join(keys, on=self.business_key_columns, how="left_semi")
        return self._hashes_of_values(current, schema)

    def _hashes_of_values(self, current: DataFrame, schema: StructType) -> DataFrame:
        """Key and row hash of target rows, over the columns of ``schema`` only."""

        aligned = current.select(*aligned_columns(current, schema))
        return aligned.withColumn(
            _COMPARE_HASH, row_hash(list(schema.fieldNames()), schema)
        ).select(*[col(name) for name in self.business_key_columns], col(_COMPARE_HASH))

    # ------------------------------------------------------------- target

    def _create_target(
        self, staged: DataFrame, context: LoadContext, pinned: SourceState
    ) -> TargetCounts:
        """Initial load: create the target, its data and its properties in one commit."""

        target = self.load_manifest.target_address.table_identifier
        partition_columns = self.load_manifest.feed_specs.partition_columns

        def create(frame: DataFrame, options: dict[str, str]) -> None:
            writer = self._initial_target_frame(frame, context).writeTo(target).using("delta")
            properties = self._progress_properties(pinned) | creation_properties(
                self.spark_session, frame.schema
            )
            for key, value in properties.items():
                writer = writer.tableProperty(key, value)
            for key, value in options.items():
                writer = writer.option(key, value)
            if partition_columns:
                writer = writer.partitionedBy(
                    *[partition_column(name) for name in partition_columns]
                )
            writer.create()

        if self._fence.lease is None:
            self._check_staging_unchanged()
            with creating(target):
                create(staged, {})
        else:
            # The creating commit is the acquire (C30): the frame is read in the
            # write's own session, whose conf carries the acquire record; the
            # txn id goes in the writer options (create() ignores the session's).
            def fenced(write: FencedWrite) -> None:
                frame = self._owned_staging(self._read_staging(write.session()), context.load_time)
                create(
                    frame,
                    {key: value for key, value in write.options.items() if key != "userMetadata"},
                )

            self._fence.create("create", fenced)
        # The creating commit is version 0 of the new table; a later commit (auto
        # compaction, another writer) must not be counted.
        metrics = self._commit_metrics(self.load_manifest.target_address, 0) or {}
        inserted = int(metrics.get("numOutputRows", 0))
        return TargetCounts(inserted=inserted)

    def _enable_required_features(self, schema: StructType) -> None:
        """Enable the target's timestampNtz table feature when a TIMESTAMP_NTZ column arrives.

        Delta adds a TIMESTAMP_NTZ column (also inside a struct, array or map) to an
        existing table by schema evolution only once the table has the timestampNtz
        feature, which it never enables by itself. The feature is enabled with one
        ALTER TABLE commit right before the data commit (a re-run finds it enabled).
        """

        if not any(_has_timestamp_ntz(field_.dataType.simpleString()) for field_ in schema):
            return
        target = self.load_manifest.target_address.table_identifier
        if any(
            _has_timestamp_ntz(field_.dataType.simpleString())
            for field_ in self.spark_session.table(target).schema
        ):
            return
        detail = self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"DESCRIBE DETAIL {target}"
        ).first()
        features = (detail.asDict().get("tableFeatures") if detail is not None else None) or []
        if TIMESTAMP_NTZ_FEATURE in features:
            return
        self.configuration_context.logging.logger.info(
            "Feed %s: the change set adds a TIMESTAMP_NTZ column, so the %s table feature is "
            "enabled on %s.",
            self.feed_id,
            TIMESTAMP_NTZ_FEATURE,
            target,
        )
        # ALTER cannot be fenced: check the run's lease right before it (C30).
        self._fence.check_unfenced("table feature")
        self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"ALTER TABLE {target} SET TBLPROPERTIES "
            f"('delta.feature.{TIMESTAMP_NTZ_FEATURE}' = 'supported')"
        )

    def _widen_text_columns(self, context: LoadContext) -> None:
        """Give a CHAR(n) or VARCHAR(n) target column the wider type its source column has.

        The target took the limit over from the source when the column was created. Spark
        reports such a column as STRING, so the schema check cannot see that the source was
        widened since (to a longer VARCHAR, or to STRING without a limit), and Delta would
        refuse every longer value. Only ever widened, and only when the source itself had
        the target's type at the last loaded version: any other is the owner's own rule for
        the target. A CHAR(n) column becomes VARCHAR also at the same limit, or the target
        would go on padding its values. A limit inside a struct, array or map stays: Delta
        cannot lift it, in the source neither.
        """

        target = self.load_manifest.target_address.table_identifier
        limited = [
            (field_.name, declared)
            for field_ in self.spark_session.table(target).schema.fields
            if (declared := _text_type(field_)) is not None
        ]
        if not limited:
            return
        source = _text_types(self._read_source_schema(context.source_version))
        for name, (kind, limit) in limited:
            if name.lower() not in source:
                continue
            now = source[name.lower()]
            if now is not None and (
                now[1] < limit or (now[1] == limit and not (kind == "char" and now[0] != "char"))
            ):
                continue
            if self._text_type_at_last_load(context, name) != (kind, limit):
                continue
            wider = "STRING" if now is None else f"VARCHAR({now[1]})"
            self.configuration_context.logging.logger.info(
                "Feed %s: column %s of %s is widened from %d characters to %s, as in the source.",
                self.feed_id,
                name,
                target,
                limit,
                wider,
            )
            # ALTER cannot be fenced: check the run's lease right before it (C30).
            self._fence.check_unfenced("widen column")
            self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
                f"ALTER TABLE {target} ALTER COLUMN {quote(name)} TYPE {wider}"
            )

    def _text_type_at_last_load(self, context: LoadContext, name: str) -> tuple[str, int] | None:
        """The CHAR(n) or VARCHAR(n) the source column was at the last loaded version.

        None when it was another type, or is unknown.
        """

        if context.last_version is None:
            return None
        try:
            schema = self._read_source_table(context.last_version).schema
        except Exception as error:  # noqa: BLE001 - logged; the limit then stays
            self.configuration_context.logging.logger.warning(
                "Feed %s: the source's schema at version %d could not be read (%s); the limit "
                "of target column %s stays.",
                self.feed_id,
                context.last_version,
                error,
                name,
            )
            return None
        return _text_types(schema).get(name.lower())

    def _progress_properties(self, pinned: SourceState) -> dict[str, str]:
        properties = {
            SOURCE_VERSION_PROPERTY: str(pinned.version),
            LOAD_TYPE_PROPERTY: self.LOAD_TYPE,
            **self.vacuum_retention_properties(),
        }
        if self.KEYED:
            # A new target has every column of its first load; _record_progress looks.
            properties[STALE_COLUMNS_PROPERTY] = "[]"
        if pinned.table_id is not None:
            properties[SOURCE_TABLE_ID_PROPERTY] = pinned.table_id
        return properties

    def _record_progress(self, pinned: SourceState) -> None:
        # Progress anchor (C30): progress is only recorded after a fenced commit
        # of this epoch for this load; a load without a data commit writes an
        # empty one first.
        self._fence.anchor("progress anchor")
        properties = self._progress_properties(pinned)
        if self.KEYED:
            properties[STALE_COLUMNS_PROPERTY] = self._stale_columns()
        self._set_table_properties(self.load_manifest.target_address, properties)

    def _business_assignments(
        self, context: LoadContext, source_alias: str = "s"
    ) -> dict[str, Column]:
        """Target column (quoted) -> staging value for the business and metadata columns.

        A column the target has but the source no longer has is set to NULL, so
        rows loaded after the removal have NULL there; a new source column is
        added to the target by the MERGE's schema evolution.
        """

        staged = {name.lower() for name in context.business_columns}
        assignments: dict[str, Column] = {
            quote(name): F.col(f"{source_alias}.{quote(name)}")
            for name in [*context.business_columns, *METADATA_COLUMNS]
        }
        reserved = {name.lower() for name in METADATA_COLUMNS}
        for name in context.target_columns:
            lowered = name.lower()
            if lowered in staged or lowered in reserved or lowered.startswith("__x_"):
                continue
            assignments[quote(name)] = F.lit(None)
        return assignments


def merge_counts(result: DataFrame | None) -> tuple[int, int, int]:
    """(inserted, updated, deleted) from the metrics DataFrame a Delta MERGE returns.

    These are the metrics of the MERGE's own commit (zero when it changed nothing and
    Delta recorded no commit), never those of a later commit to the table.
    """

    row = result.first() if result is not None else None
    if row is None:
        return 0, 0, 0
    return (
        int(row["num_inserted_rows"] or 0),
        int(row["num_updated_rows"] or 0),
        int(row["num_deleted_rows"] or 0),
    )


def aligned_columns(frame: DataFrame, schema: StructType) -> list[Column]:
    """``frame``'s columns projected onto ``schema``: missing ones are NULL, types cast."""

    present = {name.lower(): name for name in frame.columns}
    columns: list[Column] = []
    for field_ in schema.fields:
        name = present.get(field_.name.lower())
        value = col(name) if name is not None else F.lit(None)
        columns.append(value.cast(field_.dataType).alias(field_.name))
    return columns


def _first_duplicate(frame: DataFrame, columns: list[str]) -> Row | None:
    """One combination of ``columns`` held by more than one row, as strings; or None.

    The values are collected cast to STRING: a key value Python cannot represent (such
    as a TIMESTAMP within a day of 0001-01-01) must still be reported as DUPLICATE_KEY.
    The count has a reserved working name, so a key column may be called ``count``.
    """

    rows = (
        frame.groupBy(*[col(name) for name in columns])
        .agg(F.count(F.lit(1)).alias(_ROWS))
        .where(F.col(_ROWS) > 1)
        .select(*[col(name).cast("string").alias(name) for name in columns])
        .limit(1)
        .collect()
    )
    return rows[0] if rows else None


def _key_value(row: Row, key: list[str]) -> dict[str, Any]:
    values = row.asDict()
    return {name: values[name] for name in key}


def _keeps_types(commit: Any) -> bool:
    """Whether the commit certainly left the declared type of every existing column alone."""

    operation = str(commit["operation"] or "").upper()
    if operation == "WRITE":
        mode = str((commit["operationParameters"] or {}).get("mode") or "")
        return mode.upper() == "APPEND"
    return operation in _TYPE_KEEPING_OPERATIONS


def _contiguous(versions: set[int]) -> list[tuple[int, int]]:
    """(first, last) of each run of versions without a gap, in order."""

    runs: list[tuple[int, int]] = []
    for version in sorted(versions):
        if runs and runs[-1][1] == version - 1:
            runs[-1] = (runs[-1][0], version)
        else:
            runs.append((version, version))
    return runs


def _split_before(ranges: list[tuple[int, int]], versions: Iterable[int]) -> list[tuple[int, int]]:
    """The ranges, with a new one started at each of ``versions`` inside them."""

    parts: list[tuple[int, int]] = []
    for first, last in ranges:
        starts = [first, *sorted(version for version in versions if first < version <= last)]
        ends = [*[version - 1 for version in starts[1:]], last]
        parts += zip(starts, ends, strict=True)
    return parts


def is_schema_incompatible(error: BaseException) -> bool:
    """Whether Delta refused a change feed range because its schema changed within it."""

    text = error_text(error)
    return any(marker in text for marker in _SCHEMA_INCOMPATIBLE_MARKERS)


def _has_timestamp_ntz(type_string: str) -> bool:
    return "timestamp_ntz" in type_string.lower()


def _text_type(field_: StructField) -> tuple[str, int] | None:
    """("char" or "varchar", n) of such a column (Spark keeps it in the metadata), else None."""

    declared = str((field_.metadata or {}).get("__CHAR_VARCHAR_TYPE_STRING", ""))
    match = re.fullmatch(r"((?:var)?char)\((\d+)\)", declared.strip().lower())
    return (match.group(1), int(match.group(2))) if match is not None else None


def _text_types(schema: StructType) -> dict[str, tuple[str, int] | None]:
    """The CHAR(n) or VARCHAR(n) of each text column (None: STRING), by lower-case name."""

    return {
        field_.name.lower(): _text_type(field_)
        for field_ in schema.fields
        if isinstance(field_.dataType, StringType)
    }


def _path_part(name: str) -> str:
    """One part of a column path as DESCRIBE HISTORY writes it: quoted when it has a dot."""

    return "`" + name.replace("`", "``") + "`" if "." in name else name


def _top_level_name(path: str | None) -> str | None:
    """The column a path from DESCRIBE HISTORY names; None for a field inside a column."""

    if not path or "." not in path:
        return path or None
    name = path[1:-1].replace("``", "`")
    return name if _path_part(name) == path else None


def _column_paths(schema: StructType) -> set[str]:
    """Every column and nested field of ``schema`` as DESCRIBE HISTORY writes it, lower case."""

    paths: set[str] = set()

    def add(data_type: DataType, prefix: str) -> None:
        if isinstance(data_type, StructType):
            for field_ in data_type.fields:
                path = prefix + _path_part(field_.name)
                paths.add(path.lower())
                add(field_.dataType, path + ".")
        elif isinstance(data_type, ArrayType):
            add(data_type.elementType, prefix + "element.")
        elif isinstance(data_type, MapType):
            add(data_type.keyType, prefix + "key.")
            add(data_type.valueType, prefix + "value.")

    add(schema, "")
    return paths


def _json_names(value: Any) -> list[str]:
    """The column paths of a DESCRIBE HISTORY 'columns' parameter (a JSON list)."""

    if not value:
        return []
    try:
        names = json.loads(value)
    except (TypeError, ValueError):
        return []
    if not isinstance(names, list):
        return []
    return [name for name in names if isinstance(name, str)]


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
