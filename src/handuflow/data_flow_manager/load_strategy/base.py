"""Base class for HanduFLOW load strategies."""

from __future__ import annotations
import os
import re
from typing import Any
from abc import ABC, abstractmethod
from ..dataclass.load_manifest import LoadManifest
from ..dataclass.transfer_config import TransferConfig
from ..dataclass.load_result import LoadResult
from ...dataclasses.address import Address
from ..dataclass.enforce_schema import EnforceSchema
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType
from ...platform.configurator import ConfigurationContext
from ...platform.exceptions import DataFlowError, LoadErrors
from ...platform.storage.path import StoragePath
from ...platform.storage.providers.local import LocalStorageProvider
from delta.tables import DeltaTable

# Delta's default minimum VACUUM retention (delta.deletedFileRetentionDuration).
MIN_VACUUM_RETENTION_HOURS = 168

# A URI such as s3://bucket/x.sql or dbfs:/x.sql (two letters at least, so a
# Windows drive letter is not taken for a scheme).
_URI_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]+:")

# Spark error conditions that mean the source table, or its namespace, does not exist.
_NOT_FOUND_CONDITIONS = ("TABLE_OR_VIEW_NOT_FOUND", "SCHEMA_NOT_FOUND")


class LoadStrategy(ABC):
    """Abstract base class for all load strategies."""

    def __init__(
        self, load_manifest: LoadManifest, configuration_context: ConfigurationContext
    ) -> None:
        self.load_manifest = load_manifest
        self.configuration_context = configuration_context
        self.spark_session: SparkSession = configuration_context.spark_config.spark

    def _set_table_property(
        self,
        table: Address,
        key: str,
        value: str,
    ) -> bool:
        """Set a property on a Delta table if it exists."""

        if self._read_delta_version(table) == -1:
            return False

        self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f""" 
            ALTER TABLE {table.table_identifier}
            SET TBLPROPERTIES (
                '{key}' = '{value}'
            )
            """
        )  # pyright: ignore[reportUnknownMemberType]

        return True

    def _get_table_property(
        self,
        table: Address,
        key: str,
    ) -> str | None:
        """Get a property from a Delta table if it exists."""

        if self._read_delta_version(table) == -1:
            return None

        properties_df = (
            self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
                f"SHOW TBLPROPERTIES {table.table_identifier} ('{key}')"
            )
        )

        row = properties_df.first()

        if row is None:
            return None

        return str(row["value"])

    def _to_spark_schema_json(self, schema: EnforceSchema) -> dict[str, Any]:
        """Convert an EnforceSchema to Spark StructType JSON representation."""

        return {
            "type": schema.type,
            "fields": [
                {
                    "name": field.name,
                    "type": field.type,
                    "nullable": field.nullable,
                    "metadata": field.metadata,
                }
                for field in schema.fields
            ],
        }

    def _generate_source_data_frame(self) -> DataFrame:
        """Generate the DataFrame of rows to load.

        Without custom selection this is the source table; with it, the result
        of the feed's custom selection SQL. A configured enforce_schema is then
        applied in both cases.
        """
        custom_selection = self.load_manifest.feed_specs.custom_selection
        if custom_selection is None or not custom_selection.enabled:
            source_df = self._read_source_table()
        else:
            source_df = self._run_custom_selection(custom_selection.sql_file)

        enforce_schema = self.load_manifest.feed_specs.enforce_schema
        if enforce_schema is not None:
            source_df = self._apply_enforce_schema(source_df, enforce_schema)

        return source_df

    def _read_source_table(self) -> DataFrame:
        """Return the source table.

        Raises SOURCE_NOT_FOUND when the table (or its namespace) does not exist,
        and SOURCE_UNREADABLE for any other analysis error (permissions, a broken
        view definition, a catalog failure), so a missing table is never misreported.
        """

        source_address = self.load_manifest.source_address
        try:
            return self.spark_session.table(source_address.table_identifier)
        except AnalysisException as error:
            condition = error.getCondition() or ""
            not_found = condition.startswith(_NOT_FOUND_CONDITIONS)
            raise DataFlowError(
                LoadErrors.SOURCE_NOT_FOUND if not_found else LoadErrors.SOURCE_UNREADABLE,
                cause=error,
                feed=self.load_manifest.feed_meta.unique_identifier,
                source=source_address.table_identifier,
            ) from error

    def _resolve_sql_file(self, sql_file: str) -> StoragePath:
        """Resolve a custom selection SQL file against the HanduFLOW directory.

        An absolute path or a URI (``s3://...``, ``dbfs:/...``) is used as-is;
        a relative path is relative to configuration_context.storage_path.
        """

        if os.path.isabs(sql_file) or _URI_SCHEME.match(sql_file):
            return StoragePath(sql_file)

        base = getattr(self.configuration_context, "storage_path", None)
        if base is None:
            return StoragePath(sql_file)
        return StoragePath(f"{str(base).rstrip('/')}/{sql_file}")

    def _read_sql_file(self, path: StoragePath) -> str:
        """Read a SQL file through the configured storage provider."""

        storage_manager = getattr(self.configuration_context, "storage_manager", None)
        provider = (
            storage_manager.provider if storage_manager is not None else LocalStorageProvider()
        )
        return provider.read(path).decode("utf-8")

    def _run_custom_selection(self, sql_file: str | None) -> DataFrame:
        """Return the rows selected by the feed's custom selection SQL file."""

        feed = self.load_manifest.feed_meta.unique_identifier
        if sql_file is None or not sql_file.strip():
            raise DataFlowError(LoadErrors.CUSTOM_SELECTION_SQL_FILE_MISSING, feed=feed)

        path = self._resolve_sql_file(sql_file.strip())
        try:
            query = self._read_sql_file(path)
        except Exception as error:
            raise DataFlowError(
                LoadErrors.CUSTOM_SELECTION_SQL_FILE_UNREADABLE,
                cause=error,
                feed=feed,
                sql_file=path.uri,
            ) from error

        try:
            return self.spark_session.sql(query)  # pyright: ignore[reportUnknownMemberType]
        except Exception as error:
            raise DataFlowError(
                LoadErrors.CUSTOM_SELECTION_QUERY_FAILED,
                cause=error,
                feed=feed,
                sql_file=path.uri,
            ) from error

    def _apply_enforce_schema(self, source_df: DataFrame, schema: EnforceSchema) -> DataFrame:
        """Select the schema's fields, in its order, cast to the schema's types."""

        struct = StructType.fromJson(self._to_spark_schema_json(schema))
        columns = [
            F.col(f"`{field.name.replace('`', '``')}`").cast(field.dataType).alias(field.name)
            for field in struct.fields
        ]
        try:
            return source_df.select(*columns)
        except AnalysisException as error:
            raise DataFlowError(
                LoadErrors.ENFORCE_SCHEMA_MISMATCH,
                cause=error,
                feed=self.load_manifest.feed_meta.unique_identifier,
                expected=[field.name for field in struct.fields],
                found=source_df.columns,
            ) from error

    def _detect_source_target_change(
        self,
        source_address: Address,
        target_address: Address,
        source_version: int,
    ) -> bool:
        """Detect if the source data has changed since the last load.

        A source without a version (not Delta, or unreadable history) cannot be
        compared, so it is always treated as changed.
        """
        if source_version == -1:
            return True

        target_version = self._get_table_property(
            target_address, "handuflow.sourceVersion"
        )

        if target_version is not None:
            return str(source_version) != target_version
        else:
            return True

    def _generate_transfer_config(
        self, source_address: Address, target_address: Address
    ) -> TransferConfig:
        """Perform any necessary activities before executing the load."""
        source_version = self._read_delta_version(source_address)
        return TransferConfig(
            source_data_frame=self._generate_source_data_frame(),
            staging_layer_identifier=self.configuration_context.staging_layer.get_table_identifier(
                target_address.namespace_str,
                target_address.name,
            ),
            is_source_changed=self._detect_source_target_change(
                source_address, target_address, source_version
            ),
            source_version=source_version,
        )

    @abstractmethod
    def execute(self) -> LoadResult:
        raise NotImplementedError

    def _target_prep(self) -> Address:
        """Create the target namespace, in the target's catalog, if it is missing."""

        self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"CREATE SCHEMA IF NOT EXISTS {self.load_manifest.target_address.namespace_identifier};"
        )

        return self.load_manifest.target_address

    @abstractmethod
    def _build_staging_layer(self) -> str:
        self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"CREATE SCHEMA IF NOT EXISTS {self.configuration_context.staging_layer.staging_layer_namespace};"
        )

    def _enforce_vacuum_on_table(self, table_address: Address):
        """Enforce the configured Delta vacuum retention on the target dataset.

        Delta refuses a retention below its safety minimum (168 hours by
        default) unless spark.databricks.delta.retentionDurationCheck.enabled
        is switched off. That switch is session-wide, so turning it off here
        would affect every other feed running on the same SparkSession. The
        check is therefore left on: validation already rejects vacuum_hours
        below 168, and execute() calls _check_vacuum_retention() before any
        data is written. A VACUUM that Delta still refuses (for example a
        table with a longer deletedFileRetentionDuration) raises VACUUM_FAILED.
        """
        vacuum_hours = self.load_manifest.feed_meta.vacuum_hours
        table_identifier = table_address.table_identifier
        try:
            self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
                sqlQuery=f"VACUUM {table_identifier} RETAIN {vacuum_hours} HOURS"
            )
        except Exception as error:
            raise DataFlowError(
                LoadErrors.VACUUM_FAILED,
                cause=error,
                feed=self.load_manifest.feed_meta.unique_identifier,
                target=table_identifier,
                vacuum_hours=vacuum_hours,
            ) from error

    def _check_vacuum_retention(self) -> None:
        """Fail before loading when vacuum_hours is below Delta's safe minimum."""

        vacuum_hours = self.load_manifest.feed_meta.vacuum_hours
        if vacuum_hours < MIN_VACUUM_RETENTION_HOURS:
            raise DataFlowError(
                LoadErrors.VACUUM_RETENTION_TOO_SHORT,
                feed=self.load_manifest.feed_meta.unique_identifier,
                vacuum_hours=vacuum_hours,
                minimum=MIN_VACUUM_RETENTION_HOURS,
            )

    def _address_to_dataframe(self, table_address: Address) -> DataFrame:
        """Read source data from a catalog table."""
        table_identifier = table_address.table_identifier
        return self.spark_session.read.format(table_address.format).table(
            table_identifier
        )

    def _read_delta_version(self, table: Address) -> int:
        """Read the latest Delta table version."""

        if table.format.lower() != "delta":
            return -1

        try:
            delta_table = DeltaTable.forName(
                self.spark_session,
                table.table_identifier,
            )

            latest_version = delta_table.history(1).select("version").first()

            if latest_version is None:
                return -1

            return int(latest_version["version"])

        except Exception:
            return -1

    def _optimize_table(self, table: Address) -> None:
        """Optimize the target Delta table."""

        optimize_command = self.load_manifest.feed_specs.optimize_command

        if optimize_command is None or not optimize_command.enabled:
            return

        if table.format != "delta":
            raise ValueError(
                f"OPTIMIZE is only supported for Delta tables. "
                f"Got format={table.format!r}."
            )

        command = f"OPTIMIZE {table.table_identifier}"

        if optimize_command.where:
            conditions = [
                f"`{column}` = '{value}'"
                for condition in optimize_command.where
                for column, value in condition.items()
            ]

            command += f" WHERE {' AND '.join(conditions)}"

        if optimize_command.zorder_by:
            columns = ", ".join(f"`{column}`" for column in optimize_command.zorder_by)

            command += f" ZORDER BY ({columns})"

        try:
            self.spark_session.sql(command)  # pyright: ignore[reportUnknownMemberType]
        except Exception as error:
            raise DataFlowError(
                LoadErrors.OPTIMIZE_FAILED,
                cause=error,
                feed=self.load_manifest.feed_meta.unique_identifier,
                target=table.table_identifier,
            ) from error

    def _enforce_partitioning(self, table: Address) -> None:
        """Enforce the configured partitioning on a Delta table."""

        if table.format != "delta":
            raise ValueError(
                f"Partitioning is only supported for Delta tables. "
                f"Got format={table.format}."
            )
        requested_partition_columns = self.load_manifest.feed_specs.partition_columns
        if len(requested_partition_columns) != len(set(requested_partition_columns)):
            raise ValueError("Partition columns must be unique.")
        if any(not column.strip() for column in requested_partition_columns):
            raise ValueError("Partition columns must not contain empty column names.")

        table_identifier = table.table_identifier
        detail_df = self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"DESCRIBE DETAIL {table_identifier}"
        )
        detail = detail_df.select("partitionColumns").first()
        if detail is None:
            raise ValueError(
                f"Unable to retrieve table details for {table_identifier}."
            )
        current_partition_columns = list(detail["partitionColumns"])
        # No partitioning change is required.
        if current_partition_columns == requested_partition_columns:
            return
        # Build the PARTITIONED BY clause only when partitioning
        # has been requested. An empty list means unpartitioned.
        partition_clause = ""
        if requested_partition_columns:
            columns = ", ".join(f"`{column}`" for column in requested_partition_columns)
            partition_clause = f"PARTITIONED BY ({columns})"

        sql_str = f"""  
            CREATE OR REPLACE TABLE {table_identifier} 
            USING DELTA
            {partition_clause}
            AS
            SELECT *
            FROM {table_identifier}
            """

        self.spark_session.sql(sql_str)  # pyright: ignore[reportUnknownMemberType]
