"""Full load strategy: the target is an exact copy of the source."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ...dataclasses.address import Address
from ...platform.configurator import ConfigurationContext
from ...platform.exceptions import DataFlowError, HanduflowError, LoadErrors
from ..dataclass.load_manifest import LoadManifest
from ..dataclass.load_result import LoadResult
from ..housekeeping import RECORD_AFTER_SECONDS
from ..lease import FencedWrite
from ..run_snapshot import (
    ProgressAhead,
    classify_progress_ahead,
    guard_custom_selection,
    superseded_error,
)
from .base import (
    LOAD_TYPE_PROPERTY,
    MODE_INITIAL,
    MODE_RELOAD,
    MODE_UNCHANGED,
    SELECTION_PROPERTY,
    SELECTION_UNKNOWN,
    SOURCE_TABLE_ID_PROPERTY,
    SOURCE_VERSION_PROPERTY,
    LoadStrategy,
    TableState,
    TargetMoved,
    creation_properties,
    is_reserved_column,
    load_timestamp,
    partition_column,
    quote,
)
from .fencing import CreateRaced, check_pin_table_id, creating, pin_version, snapshot_pin
from .selection import unchanged_seconds

# How often a FULL_LOAD is planned again after another run created the target first.
_MAX_ATTEMPTS = 3


class FullLoadStrategy(LoadStrategy):
    """Replace the target, data and schema, with the source whenever its version changed."""

    LOAD_TYPE = "FULL_LOAD"

    def __init__(
        self, load_manifest: LoadManifest, configuration_context: ConfigurationContext
    ) -> None:
        super().__init__(load_manifest=load_manifest, configuration_context=configuration_context)

    def execute(self) -> LoadResult:
        """Run the standard load sequence with an overwrite of the target.

        A first create that lost to another creator, and a load whose staging table
        another run replaced (a missing target has no lease yet, so two first runs
        can both stage), is planned again, at most ``_MAX_ATTEMPTS`` times; then the
        load fails with CONCURRENT_LOAD. Another run's staging rows are never loaded.
        """

        cause: Exception | None = None
        for _attempt in range(_MAX_ATTEMPTS):
            self.staged_commit = None
            try:
                return self._execute_once()
            except (CreateRaced, TargetMoved) as raced:
                reason, cause = str(raced), raced
            except HanduflowError:
                raise
            except Exception as error:
                if not self._staging_replaced(error):
                    raise
                reason, cause = "another run rewrote the staging table", error
            self.configuration_context.logging.logger.warning(
                "Feed %s: %s; nothing was recorded, the load is planned again.",
                self.feed_id,
                reason,
            )
        raise DataFlowError(
            LoadErrors.CONCURRENT_LOAD,
            cause=cause,
            feed=self.feed_id,
            target=self.load_manifest.target_address.table_identifier,
            attempts=_MAX_ATTEMPTS,
        ) from cause

    def _execute_once(self) -> LoadResult:
        started_at = datetime.now()
        logger = self.configuration_context.logging.logger
        source = self.load_manifest.source_address
        target = self._delta_target()

        self._check_vacuum_retention()
        self._fence.start_attempt()
        self._fence.ensure_held()
        load_time = load_timestamp()

        # 1. Pin the source version; every read of the source uses it. The run
        # snapshot's version, when the run pinned one, so the load reads what the
        # PRE_LOAD checks checked.
        pin = snapshot_pin(self.configuration_context, self.feed_id)
        if pin is not None:
            source_version = pin_version(pin)
            check_pin_table_id(self.feed_id, pin, self._source_table_id())
        else:
            source_version = self._read_delta_version(source)
        source_df = self._generate_source_data_frame(source_version)
        # The pin's own id: a source recreated since the check above must not have its
        # new id recorded with the version of the old one.
        if pin is not None:
            source_table_id = pin.table_id
        else:
            source_table_id = self._source_table_id() if source_version >= 0 else None
        self._pinned_from_snapshot = pin is not None

        # 2. and 3. The last loaded version, and the preconditions.
        target_state = self._describe_table(target)
        if target_state is not None and target_state.load_type not in (None, self.LOAD_TYPE):
            raise DataFlowError(
                LoadErrors.LOAD_TYPE_MISMATCH,
                feed=self.feed_id,
                target=target.table_identifier,
                target_load_type=target_state.load_type,
                load_type=self.LOAD_TYPE,
            )
        target_state = self._finish_creation(target, target_state)
        business_columns = list(source_df.columns)
        self._check_reserved_columns(business_columns)

        # 4. Decide what to do.
        self._quiet_for = 0.0
        mode = self._decide(target_state, source_version, source_table_id)
        selection = self._selection
        if mode == MODE_UNCHANGED and (
            self._selection_changed(target_state) or self._columns_changed(source_df)
        ):
            mode = MODE_RELOAD
        if mode == MODE_UNCHANGED:
            logger.info(
                "Feed %s: the source is unchanged, the target is not reloaded.", self.feed_id
            )
            if self._quiet_for > RECORD_AFTER_SECONDS:
                self._fence.anchor("progress anchor")
                self._set_table_properties(target, self._progress(source_version, target_state))
            return self._result(
                started_at,
                mode=mode,
                source_version=source_version,
                target_version=self._loaded_target_version(),
            )

        # 5. Write the staging table.
        def stage() -> DataFrame:
            return self._write_staging(
                self._add_metadata(
                    source_df,
                    business_columns,
                    load_time,
                    F.lit(source_version if source_version >= 0 else None),
                )
            )

        if (
            pin is not None
            and selection is not None
            and not selection.source_pinned
            and self._feed_has_pre_load()
        ):
            # The selection SQL may read the latest source (through a view): the source
            # must stay at the pin before and after the staging write (its only execution).
            # Only for feeds with PRE_LOAD checks (design 7.5): without checks
            # there is nothing the load could contradict.
            staged = guard_custom_selection(self.spark_session, [pin], stage, feed_id=self.feed_id)
        else:
            staged = stage()
        # Only this run's rows are read back from staging.
        staged = self._owned_staging(staged, load_time)
        records = staged.count()
        self._check_partition_values(staged, list(self.load_manifest.feed_specs.partition_columns))

        # 6. Load the target from staging in one commit: data, schema and partitioning.
        self._target_prep()
        logger.info(
            "Feed %s: full load of %s into %s.",
            self.feed_id,
            source.table_identifier,
            target.table_identifier,
        )
        properties = self._progress(source_version, target_state)
        if source_table_id is not None:
            properties[SOURCE_TABLE_ID_PROPERTY] = source_table_id
        if target_state is not None and properties.get(SELECTION_PROPERTY) is not None:
            # The source need not have changed, so if this run stops between its overwrite
            # and recording what it loaded, only this tells a later run that the target may
            # hold something else than the properties say.
            self._set_table_properties(target, {SELECTION_PROPERTY: SELECTION_UNKNOWN})
        partition_columns = self.load_manifest.feed_specs.partition_columns
        if target_state is not None:
            self._enable_column_mapping(target.table_identifier, staged.schema)

        def create(frame: DataFrame, options: dict[str, str]) -> None:
            # Initial load of a new target (C38): data, schema, partitioning and the
            # progress properties in its one creating commit (7. is part of 6.).
            creator = frame.writeTo(target.table_identifier).using("delta")
            for key, value in (
                properties | creation_properties(self.spark_session, frame.schema)
            ).items():
                creator = creator.tableProperty(key, value)
            for key, value in options.items():
                creator = creator.option(key, value)
            if partition_columns:
                creator = creator.partitionedBy(
                    *[partition_column(name) for name in partition_columns]
                )
            creator.create()

        def overwrite(frame: DataFrame, options: dict[str, str]) -> None:
            writer = frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
            if partition_columns:
                writer = writer.partitionBy(*[quote(name) for name in partition_columns])
            writer.options(**options).saveAsTable(target.table_identifier)

        if self._fence.lease is None:
            self._check_staging_unchanged()
            if target_state is None:
                with creating(target.table_identifier):
                    create(staged, {})
            else:
                overwrite(staged, {})
                self._check_staging_unchanged()
                # 7. Record progress.
                self._set_table_properties(target, properties)
        elif self._fence.deferred:
            # First create: the creating commit is the acquire (lease.confirm). The
            # frame must be read in the write's own session, whose conf carries the
            # record; the txn id goes in the writer options (create() ignores the
            # session's txn confs). A target another run created meanwhile makes
            # create() fail as a create race: the load is planned again.
            def fenced_create(write: FencedWrite) -> None:
                frame = self._owned_staging(self._read_staging(write.session()), load_time)
                create(
                    frame,
                    {key: value for key, value in write.options.items() if key != "userMetadata"},
                )

            self._fence.create("create", fenced_create)
        else:
            # saveAsTable overwrite (not createOrReplace) keeps the table's
            # properties, such as delta.enableChangeDataFeed.
            self._fence.commit("overwrite", lambda write: overwrite(staged, write.options))
            self._check_staging_unchanged()
            # 7. Record progress (ALTER, checked against the lease right before it).
            self._set_table_properties(target, properties)

        if target_state is None:
            self._finish_creation(target, self._describe_table(target))

        # 8. Maintain.
        self._optimize_table(target)
        self._enforce_vacuum_on_table(target)

        logger.info(
            "Feed %s: %d rows written to %s.", self.feed_id, records, target.table_identifier
        )
        return self._result(
            started_at,
            mode=mode,
            source_version=source_version,
            target_version=self._loaded_target_version(),
            read=records,
            inserted=records,
            written=records,
        )

    def _delta_target(self) -> Address:
        """The target address, as the Delta table FULL_LOAD always writes.

        The target is written with format("delta") whatever target.format says, so
        its version and handuflow.* properties are read and recorded as Delta's.
        A target.format other than delta is reported once per load as a warning.
        """

        target = self.load_manifest.target_address
        if target.format.strip().lower() == "delta":
            return target
        self.configuration_context.logging.logger.warning(
            "Feed %s: target.format is %r, but FULL_LOAD always writes a Delta table; "
            "%s is written and tracked as a Delta table.",
            self.feed_id,
            target.format,
            target.table_identifier,
        )
        return replace(target, format="delta")

    def _decide(
        self,
        target_state: TableState | None,
        source_version: int,
        source_table_id: str | None,
    ) -> str:
        """INITIAL, RELOAD or UNCHANGED; SOURCE_VERSION_REGRESSED when the source went back."""

        if target_state is None:
            return MODE_INITIAL
        last_version = target_state.source_version
        if last_version is None:
            return MODE_INITIAL
        if source_version < 0:
            # A source without a Delta version cannot be compared: always reload.
            return MODE_RELOAD
        recorded_id = target_state.source_table_id
        if (
            recorded_id is not None
            and source_table_id is not None
            and recorded_id != source_table_id
        ):
            # The source was recreated: its versions say nothing about the target, even
            # when they restart below the recorded one.
            return MODE_RELOAD
        if last_version > source_version:
            if self._superseded(target_state, source_version, source_table_id):
                raise superseded_error(
                    feed_id=self.feed_id,
                    target=self.load_manifest.target_address.table_identifier,
                    pinned_version=source_version,
                    recorded_version=last_version,
                )
            raise DataFlowError(
                LoadErrors.SOURCE_VERSION_REGRESSED,
                feed=self.feed_id,
                source=self.load_manifest.source_address.table_identifier,
                source_version=source_version,
                last_loaded_version=last_version,
            )
        if recorded_id is not None and source_table_id is None:
            # Without the source's id a recreated source cannot be ruled out, so the
            # target is reloaded rather than reported unchanged (a reload is always
            # correct for FULL_LOAD).
            self.configuration_context.logging.logger.warning(
                "Feed %s: the Delta table id of source %s could not be read, so it cannot be "
                "told whether the source was recreated; the target is reloaded.",
                self.feed_id,
                self.load_manifest.source_address.table_identifier,
            )
            return MODE_RELOAD
        quiet = self._quiet_seconds(self.load_manifest.source_address, last_version, source_version)
        if quiet is None:
            return MODE_RELOAD
        self._quiet_for = quiet
        return MODE_UNCHANGED

    def _progress(self, source_version: int, target_state: TableState | None) -> dict[str, str]:
        """The properties that record what the target holds (without the source's id)."""

        properties = {
            LOAD_TYPE_PROPERTY: self.LOAD_TYPE,
            SOURCE_VERSION_PROPERTY: str(source_version),
            **self.vacuum_retention_properties(),
        }
        recorded = target_state.properties.get(SELECTION_PROPERTY) if target_state else None
        if self._selection is not None:
            properties[SELECTION_PROPERTY] = self._selection.fingerprint or SELECTION_UNKNOWN
        elif recorded:
            properties[SELECTION_PROPERTY] = ""
        return properties

    def _columns_changed(self, source: DataFrame) -> bool:
        """Whether the target's business columns differ from the ones this load would write.

        The source need not have changed for that: a field was added to enforce_schema,
        removed from it, or given another type.
        """

        target = self.spark_session.table(self.load_manifest.target_address.table_identifier)

        def types(frame: DataFrame) -> dict[str, str]:
            return {
                field.name.lower(): field.dataType.simpleString()
                for field in frame.schema.fields
                if not is_reserved_column(field.name)
            }

        return types(source) != types(target)

    def _selection_changed(self, target_state: TableState | None) -> bool:
        """Whether the target may differ from the custom selection although the source did not
        change.

        True when the query, a table it reads or (for a query that uses the clock) the day
        changed since the last load, when custom_selection was switched on or off, and
        when the query reads something whose version is unknown.
        """

        recorded = target_state.properties.get(SELECTION_PROPERTY) if target_state else None
        if self._selection is None:
            return bool(recorded)
        fingerprint = self._selection.fingerprint
        if fingerprint is None:
            self.configuration_context.logging.logger.info(
                "Feed %s: custom_selection reads something whose version is unknown (a table "
                "that is not a Delta table, for example), so the target is loaded every time.",
                self.feed_id,
            )
            return True
        quiet = unchanged_seconds(self.spark_session, recorded, self._selection)
        if quiet is None:
            return True
        self._quiet_for = max(self._quiet_for, quiet)
        return False

    def _feed_has_pre_load(self) -> bool:
        """Whether the run snapshot records PRE_LOAD checks for this feed."""

        snapshot = getattr(self.configuration_context, "run_snapshot", None)
        return snapshot is not None and snapshot.has_pre_load(self.feed_id)

    def _superseded(
        self, target_state: TableState, source_version: int, source_table_id: str | None
    ) -> bool:
        """The superseded rule: another run loaded past this run's snapshot version."""

        recorded = target_state.source_version
        if recorded is None:
            raise RuntimeError("superseded check needs the target's recorded source version")
        recorded_id = target_state.source_table_id
        verdict = classify_progress_ahead(
            pinned_version=source_version,
            recorded_version=recorded,
            pinned_from_snapshot=getattr(self, "_pinned_from_snapshot", False),
            source_table_id_unchanged=recorded_id is None or recorded_id == source_table_id,
            latest_version=self._read_delta_version(self.load_manifest.source_address),
        )
        return verdict is ProgressAhead.SUPERSEDED

    def _source_table_id(self) -> str | None:
        """The source's Delta table id; None (logged) when it cannot be read."""

        try:
            state = self._describe_table(self.load_manifest.source_address)
        except Exception as error:  # noqa: BLE001 - logged; _decide treats it as unknown
            self.configuration_context.logging.logger.warning(
                "Feed %s: DESCRIBE DETAIL of source %s failed (%s: %s); its table id is unknown.",
                self.feed_id,
                self.load_manifest.source_address.table_identifier,
                type(error).__name__,
                error,
            )
            return None
        return state.table_id if state is not None else None
