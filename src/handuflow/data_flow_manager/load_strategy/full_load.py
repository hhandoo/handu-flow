"""Full load strategy: the target is an exact copy of the source."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime

from pyspark.sql import functions as F

from ...dataclasses.address import Address
from ...platform.configurator import ConfigurationContext
from ...platform.exceptions import DataFlowError, LoadErrors
from ..dataclass.load_manifest import LoadManifest
from ..dataclass.load_result import LoadResult
from .base import (
    LOAD_TYPE_PROPERTY,
    MODE_INITIAL,
    MODE_RELOAD,
    MODE_UNCHANGED,
    SOURCE_TABLE_ID_PROPERTY,
    SOURCE_VERSION_PROPERTY,
    LoadStrategy,
    TableState,
    load_timestamp,
)


class FullLoadStrategy(LoadStrategy):
    """Replace the target, data and schema, with the source whenever its version changed."""

    LOAD_TYPE = "FULL_LOAD"

    def __init__(
        self, load_manifest: LoadManifest, configuration_context: ConfigurationContext
    ) -> None:
        super().__init__(load_manifest=load_manifest, configuration_context=configuration_context)

    def execute(self) -> LoadResult:
        """Run the standard load sequence with an overwrite of the target."""

        started_at = datetime.now()
        load_time = load_timestamp()
        logger = self.configuration_context.logging.logger
        source = self.load_manifest.source_address
        target = self._delta_target()

        self._check_vacuum_retention()

        # 1. Pin the source version; every read of the source uses it.
        source_version = self._read_delta_version(source)
        source_df = self._generate_source_data_frame(source_version)
        source_table_id = self._source_table_id() if source_version >= 0 else None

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
        business_columns = list(source_df.columns)
        self._check_reserved_columns(business_columns)

        # 4. Decide what to do.
        mode = self._decide(target_state, source_version, source_table_id)
        if mode == MODE_UNCHANGED:
            logger.info(
                "Feed %s: the source is unchanged, the target is not reloaded.", self.feed_id
            )
            return self._result(
                started_at,
                mode=mode,
                source_version=source_version,
                target_version=self._read_delta_version(target),
            )

        # 5. Write the staging table.
        staged = self._write_staging(
            self._add_metadata(
                source_df,
                business_columns,
                load_time,
                F.lit(source_version if source_version >= 0 else None),
            )
        )
        records = staged.count()

        # 6. Load the target from staging in one commit: data, schema and partitioning.
        self._target_prep()
        logger.info(
            "Feed %s: full load of %s into %s.",
            self.feed_id,
            source.table_identifier,
            target.table_identifier,
        )
        writer = staged.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        partition_columns = self.load_manifest.feed_specs.partition_columns
        if partition_columns:
            writer = writer.partitionBy(*partition_columns)
        writer.saveAsTable(target.table_identifier)

        # 7. Record progress.
        properties = {
            LOAD_TYPE_PROPERTY: self.LOAD_TYPE,
            SOURCE_VERSION_PROPERTY: str(source_version),
            **self.vacuum_retention_properties(),
        }
        if source_table_id is not None:
            properties[SOURCE_TABLE_ID_PROPERTY] = source_table_id
        self._set_table_properties(target, properties)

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
            target_version=self._read_delta_version(target),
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
        if last_version > source_version:
            raise DataFlowError(
                LoadErrors.SOURCE_VERSION_REGRESSED,
                feed=self.feed_id,
                source=self.load_manifest.source_address.table_identifier,
                source_version=source_version,
                last_loaded_version=last_version,
            )
        recorded_id = target_state.source_table_id
        if (
            recorded_id is not None
            and source_table_id is not None
            and recorded_id != source_table_id
        ):
            # The source was recreated: its versions say nothing about the target.
            return MODE_RELOAD
        if last_version == source_version:
            return MODE_UNCHANGED
        return MODE_RELOAD

    def _source_table_id(self) -> str | None:
        try:
            state = self._describe_table(self.load_manifest.source_address)
        except Exception:  # noqa: BLE001 - the id is only an extra safety check
            return None
        return state.table_id if state is not None else None
