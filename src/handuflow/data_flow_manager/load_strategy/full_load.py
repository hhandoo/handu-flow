"""Full load strategy."""

from __future__ import annotations

from datetime import datetime

from .base import LoadStrategy
from ..dataclass.load_result import LoadResult
from ..dataclass.load_manifest import LoadManifest
from ...platform.configurator import ConfigurationContext


from pyspark.sql import functions as F
from pyspark.sql import DataFrame


class FullLoadStrategy(LoadStrategy):
    """Strategy for performing a full load."""

    def __init__(
        self, load_manifest: LoadManifest, configuration_context: ConfigurationContext
    ) -> None:
        super().__init__(
            load_manifest=load_manifest, configuration_context=configuration_context
        )
        self.load_manifest = load_manifest
        self.transfer_config = self._generate_transfer_config(
            self.load_manifest.source_address, self.load_manifest.target_address
        )

        self.__load_type = "FULL_LOAD"

    def add_staging_metadata(self, df: DataFrame, run_id: str) -> DataFrame:
        """Add HanduFLOW enterprise staging metadata columns to a DataFrame."""

        return (
            df.withColumn("__x_run_id", F.lit(run_id))
            .withColumn(
                "__x_row_hash",
                F.sha2(
                    F.to_json(
                        F.struct(*[F.col(column_name) for column_name in df.columns])
                    ),
                    256,
                ),
            )
            .withColumn("__x_load_type", F.lit(self.__load_type))
            .withColumn("__x_ingestion_date", F.current_timestamp())
        )

    def _build_staging_layer(self) -> str:
        super()._build_staging_layer()
        staging_table_name = self.transfer_config.staging_layer_identifier
        raw_incoming_df = self.transfer_config.source_data_frame
        decorated_incoming_df = self.add_staging_metadata(
            df=raw_incoming_df, run_id=self.configuration_context.run_id
        )

        self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"DROP TABLE IF EXISTS {staging_table_name};"
        )
        decorated_incoming_df.write.format("delta").mode("overwrite").saveAsTable(
            staging_table_name
        )

        return staging_table_name

    def execute(self) -> LoadResult:
        """Replace the target, data and schema, with the source dataset."""

        started_at = datetime.now()
        logger = self.configuration_context.logging.logger
        feed_id = self.load_manifest.feed_meta.unique_identifier

        if not self.transfer_config.is_source_changed:
            logger.info("Feed %s: the source is unchanged, the target is not reloaded.", feed_id)
            return LoadResult(
                success=True,
                load_type=self.__load_type,
                started_at=started_at,
                completed_at=datetime.now(),
            )

        self._check_vacuum_retention()
        incoming_table_name = self._build_staging_layer()
        target_table = self._target_prep()
        logger.info(
            "Feed %s: full load of %s into %s.",
            feed_id,
            self.load_manifest.source_address.table_identifier,
            target_table.table_identifier,
        )
        incoming_df = self.spark_session.table(incoming_table_name)
        records = incoming_df.count()

        # A full load replaces the target including its schema and partitioning.
        writer = (
            incoming_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
        )
        partition_columns = self.load_manifest.feed_specs.partition_columns
        if partition_columns:
            writer = writer.partitionBy(*partition_columns)
        writer.saveAsTable(target_table.table_identifier)

        self._set_table_property(
            target_table, "handuflow.loadType", self.__load_type
        )

        self._optimize_table(target_table)
        self._enforce_vacuum_on_table(target_table)

        # Recorded last: if OPTIMIZE or VACUUM fails, the source still looks changed
        # on the next run, so the load and its maintenance are retried.
        self._set_table_property(
            target_table,
            "handuflow.sourceVersion",
            str(self.transfer_config.source_version),
        )

        completed_at = datetime.now()
        logger.info(
            "Feed %s: %d rows written to %s.", feed_id, records, target_table.table_identifier
        )
        return LoadResult(
            success=True,
            load_type=self.__load_type,
            started_at=started_at,
            completed_at=completed_at,
            records_read=records,
            records_written=records,
            records_inserted=records,
        )
