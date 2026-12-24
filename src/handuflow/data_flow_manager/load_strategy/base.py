"""Base class for handu-flow load strategies.

It holds what every load type shares (see docs/load-types.md): reading the
source, pinning its version, reading the target's ``handuflow.*`` properties,
the metadata columns, the staging table, recording progress, maintenance
(partitioning, OPTIMIZE, VACUUM) and the LoadResult.
"""

from __future__ import annotations

import os
import re
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, cast

from delta.tables import DeltaTable
from pyspark.errors import AnalysisException
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from ...dataclasses.address import Address
from ...platform.configurator import ConfigurationContext
from ...platform.exceptions import DataFlowError, LoadErrors
from ...platform.storage.path import StoragePath
from ...platform.storage.providers.local import LocalStorageProvider
from ..dataclass.enforce_schema import EnforceSchema
from ..dataclass.load_manifest import LoadManifest
from ..dataclass.load_result import LoadResult
from ..dataclass.transfer_config import TransferConfig
from .fencing import TargetFence

# Delta's default minimum VACUUM retention (delta.deletedFileRetentionDuration).
MIN_VACUUM_RETENTION_HOURS = 168

# A URI such as s3://bucket/x.sql or dbfs:/x.sql (two letters at least, so a
# Windows drive letter is not taken for a scheme).
_URI_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]+:")

# Spark error conditions that mean a table, or its namespace, does not exist.
_NOT_FOUND_CONDITIONS = ("TABLE_OR_VIEW_NOT_FOUND", "SCHEMA_NOT_FOUND")

# Target table properties.
LOAD_TYPE_PROPERTY = "handuflow.loadType"
SOURCE_VERSION_PROPERTY = "handuflow.sourceVersion"
SOURCE_TABLE_ID_PROPERTY = "handuflow.sourceTableId"

# Metadata columns carried by staging rows and kept in the target.
RUN_ID_COLUMN = "__x_run_id"
ROW_HASH_COLUMN = "__x_row_hash"
LOAD_TYPE_COLUMN = "__x_load_type"
INGESTION_DATE_COLUMN = "__x_ingestion_date"
SOURCE_VERSION_COLUMN = "__x_source_version"
METADATA_COLUMNS = (
    RUN_ID_COLUMN,
    ROW_HASH_COLUMN,
    LOAD_TYPE_COLUMN,
    INGESTION_DATE_COLUMN,
    SOURCE_VERSION_COLUMN,
)

# Column prefix and change feed column names no source column may use.
RESERVED_PREFIX = "__x_"
CHANGE_FEED_COLUMNS = ("_change_type", "_commit_version", "_commit_timestamp")

# The row hash serializes timestamps with microseconds and in UTC, so the hash
# neither misses a sub-millisecond change nor depends on the session time zone.
_HASH_JSON_OPTIONS = {
    "timeZone": "UTC",
    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
    "timestampNTZFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSS",
}

# LoadResult.load_mode values.
MODE_INITIAL = "INITIAL"
MODE_INCREMENTAL = "INCREMENTAL"
MODE_SNAPSHOT_COMPARISON = "SNAPSHOT_COMPARISON"
MODE_RELOAD = "RELOAD"
MODE_UNCHANGED = "UNCHANGED"


def quote(name: str) -> str:
    """Return a column or identifier part as a back-quoted SQL name."""

    return f"`{name.replace('`', '``')}`"


def col(name: str) -> Column:
    """Return a column reference that is safe for any column name."""

    return F.col(quote(name))


def is_reserved_column(name: str) -> bool:
    """Return whether a source column name is reserved by handu-flow."""

    lowered = name.lower()
    return lowered.startswith(RESERVED_PREFIX) or lowered in CHANGE_FEED_COLUMNS


def row_hash(columns: list[str]) -> Column:
    """SHA-256 of the business columns, in sorted column-name order, as JSON.

    Sorting makes the hash independent of the column order, and to_json leaves
    out null fields, so a newly added column that is null does not change it.
    """

    ordered = sorted(columns)
    return F.sha2(F.to_json(F.struct(*[col(name) for name in ordered]), _HASH_JSON_OPTIONS), 256)


@dataclass(frozen=True, slots=True)
class TableState:
    """What DESCRIBE DETAIL says about an existing table."""

    format: str
    table_id: str | None
    partition_columns: list[str] = field(default_factory=lambda: list[str]())
    properties: dict[str, str] = field(default_factory=lambda: dict[str, str]())

    @property
    def is_delta(self) -> bool:
        return self.format.lower() == "delta"

    @property
    def load_type(self) -> str | None:
        return self.properties.get(LOAD_TYPE_PROPERTY)

    @property
    def source_version(self) -> int | None:
        """The handuflow.sourceVersion property, or None when it is unset or not a number."""

        value = self.properties.get(SOURCE_VERSION_PROPERTY)
        try:
            return int(value) if value is not None else None
        except ValueError:
            return None

    @property
    def source_table_id(self) -> str | None:
        return self.properties.get(SOURCE_TABLE_ID_PROPERTY)


class LoadStrategy(ABC):
    """Abstract base class for all load strategies."""

    #: The load_details.type this strategy implements.
    LOAD_TYPE: str = ""

    def __init__(
        self, load_manifest: LoadManifest, configuration_context: ConfigurationContext
    ) -> None:
        self.load_manifest = load_manifest
        self.configuration_context = configuration_context
        self.spark_session: SparkSession = configuration_context.spark_config.spark
        #: Delta table id of the staging table this load wrote (see _write_staging).
        self.staging_table_id: str | None = None
        #: The run's lease on the target (C30); inactive without run leases.
        self._fence = TargetFence(
            configuration_context, load_manifest.target_address.table_identifier
        )

    @abstractmethod
    def execute(self) -> LoadResult:
        raise NotImplementedError

    # ------------------------------------------------------------ identity

    @property
    def feed_id(self) -> str:
        return self.load_manifest.feed_meta.unique_identifier

    @property
    def staging_identifier(self) -> str:
        """The staging table of this feed's target, as the staging layer names it."""

        target = self.load_manifest.target_address
        return self.configuration_context.staging_layer.get_table_identifier(
            target.namespace_str, target.name
        )

    def business_key(self) -> list[str]:
        """feed_specs.composite_key when given, otherwise [feed_specs.primary_key]."""

        specs = self.load_manifest.feed_specs
        if specs.composite_key:
            return list(specs.composite_key)
        return [specs.primary_key] if specs.primary_key else []

    # ---------------------------------------------------- table properties

    def _set_table_property(
        self,
        table: Address,
        key: str,
        value: str,
    ) -> bool:
        """Set a property on a Delta table if it exists."""

        return self._set_table_properties(table, {key: value})

    def _set_table_properties(self, table: Address, properties: dict[str, str]) -> bool:
        """Set several properties on a Delta table in one commit, if the table exists."""

        if self._read_delta_version(table) == -1:
            return False
        if table.table_identifier == self.load_manifest.target_address.table_identifier:
            # ALTER cannot be fenced: check the lease right before it (one statement).
            self._fence.check_unfenced("progress")

        assignments = ", ".join(
            f"'{_sql_string(key)}' = '{_sql_string(value)}'" for key, value in properties.items()
        )
        self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"ALTER TABLE {table.table_identifier} SET TBLPROPERTIES ({assignments})"
        )
        return True

    def _get_table_property(
        self,
        table: Address,
        key: str,
    ) -> str | None:
        """Get a property from a Delta table if it exists."""

        if self._read_delta_version(table) == -1:
            return None

        properties_df = self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"SHOW TBLPROPERTIES {table.table_identifier} ('{key}')"
        )

        row = properties_df.first()

        if row is None:
            return None

        return str(row["value"])

    def _describe_table(self, table: Address) -> TableState | None:
        """Return the table's format, Delta id, partitioning and properties, or None if missing."""

        try:
            row = self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
                f"DESCRIBE DETAIL {table.table_identifier}"
            ).first()
        except AnalysisException as error:
            if (error.getCondition() or "").startswith(_NOT_FOUND_CONDITIONS):
                return None
            raise
        if row is None:
            return None
        properties = cast(dict[str, str] | None, row["properties"]) or {}
        partition_columns = cast(list[str] | None, row["partitionColumns"]) or []
        return TableState(
            format=str(row["format"] or ""),
            table_id=row["id"],
            partition_columns=list(partition_columns),
            properties=dict(properties),
        )

    # -------------------------------------------------------- source reads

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

    def _generate_source_data_frame(self, version: int | None = None) -> DataFrame:
        """Generate the DataFrame of rows to load.

        Without custom selection this is the source table (at ``version`` when
        given); with it, the result of the feed's custom selection SQL. A
        configured enforce_schema is then applied in both cases.
        """
        custom_selection = self.load_manifest.feed_specs.custom_selection
        if custom_selection is None or not custom_selection.enabled:
            source_df = self._read_source_table(version)
        else:
            source_df = self._run_custom_selection(custom_selection.sql_file)

        enforce_schema = self.load_manifest.feed_specs.enforce_schema
        if enforce_schema is not None:
            source_df = self._apply_enforce_schema(source_df, enforce_schema)

        return source_df

    def _read_source_table(self, version: int | None = None) -> DataFrame:
        """Return the source table, as of ``version`` when one is given.

        Raises SOURCE_NOT_FOUND when the table (or its namespace) does not exist,
        and SOURCE_UNREADABLE for any other analysis error (permissions, a broken
        view definition, a catalog failure), so a missing table is never misreported.
        """

        source_address = self.load_manifest.source_address
        try:
            if version is not None and version >= 0:
                return (
                    self.spark_session.read.format("delta")
                    .option("versionAsOf", version)
                    .table(source_address.table_identifier)
                )
            return self.spark_session.table(source_address.table_identifier)
        except AnalysisException as error:
            condition = error.getCondition() or ""
            not_found = condition.startswith(_NOT_FOUND_CONDITIONS)
            raise DataFlowError(
                LoadErrors.SOURCE_NOT_FOUND if not_found else LoadErrors.SOURCE_UNREADABLE,
                cause=error,
                feed=self.feed_id,
                source=source_address.table_identifier,
            ) from error

    def _resolve_sql_file(self, sql_file: str) -> StoragePath:
        """Resolve a custom selection SQL file against the handu-flow directory.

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

        feed = self.feed_id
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

    def _apply_enforce_schema(
        self,
        source_df: DataFrame,
        schema: EnforceSchema,
        keep: tuple[str, ...] = (),
    ) -> DataFrame:
        """Select the schema's fields, in its order, cast to the schema's types.

        Columns named in ``keep`` (such as the change feed columns) follow unchanged.
        """

        struct = StructType.fromJson(self._to_spark_schema_json(schema))
        columns = [
            col(field.name).cast(field.dataType).alias(field.name) for field in struct.fields
        ]
        try:
            return source_df.select(*columns, *[col(name) for name in keep])
        except AnalysisException as error:
            raise DataFlowError(
                LoadErrors.ENFORCE_SCHEMA_MISMATCH,
                cause=error,
                feed=self.feed_id,
                expected=[field.name for field in struct.fields],
                found=source_df.columns,
            ) from error

    def _check_reserved_columns(self, columns: list[str]) -> None:
        """Raise RESERVED_COLUMN when a source column uses a reserved name."""

        reserved = [name for name in columns if is_reserved_column(name)]
        if reserved:
            raise DataFlowError(
                LoadErrors.RESERVED_COLUMN,
                feed=self.feed_id,
                source=self.load_manifest.source_address.table_identifier,
                columns=reserved,
            )

    # ------------------------------------------------- legacy change check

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

        target_version = self._get_table_property(target_address, SOURCE_VERSION_PROPERTY)

        if target_version is not None:
            return str(source_version) != target_version
        else:
            return True

    def _generate_transfer_config(
        self, source_address: Address, target_address: Address
    ) -> TransferConfig:
        """Pin the source version and describe what a load would transfer."""
        source_version = self._read_delta_version(source_address)
        return TransferConfig(
            source_data_frame=self._generate_source_data_frame(source_version),
            staging_layer_identifier=self.staging_identifier,
            is_source_changed=self._detect_source_target_change(
                source_address, target_address, source_version
            ),
            source_version=source_version,
        )

    # ------------------------------------------------------------- staging

    def _target_prep(self) -> Address:
        """Create the target namespace, in the target's catalog, if it is missing."""

        self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"CREATE SCHEMA IF NOT EXISTS {self.load_manifest.target_address.namespace_identifier};"
        )

        return self.load_manifest.target_address

    def _build_staging_layer(self) -> str:
        """Create the staging namespace if it is missing; return the staging table name."""

        namespace = self.configuration_context.staging_layer.staging_layer_namespace
        self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"CREATE SCHEMA IF NOT EXISTS {namespace};"
        )
        return self.staging_identifier

    def _add_metadata(
        self,
        frame: DataFrame,
        business_columns: list[str],
        load_time: datetime,
        source_version: Column,
        extra: tuple[Column, ...] = (),
    ) -> DataFrame:
        """Select the business columns and append the metadata columns."""

        return frame.select(
            *[col(name) for name in business_columns],
            F.lit(self.configuration_context.run_id).cast("string").alias(RUN_ID_COLUMN),
            row_hash(business_columns).alias(ROW_HASH_COLUMN),
            F.lit(self.LOAD_TYPE).alias(LOAD_TYPE_COLUMN),
            F.lit(load_time).cast("timestamp").alias(INGESTION_DATE_COLUMN),
            source_version.cast("bigint").alias(SOURCE_VERSION_COLUMN),
            *extra,
        )

    def _write_staging(self, frame: DataFrame) -> DataFrame:
        """Drop and rewrite this target's staging table with ``frame``; return the staged rows.

        The Delta table id of the staging table just written is kept in
        ``staging_table_id``, so a load can tell whether another run replaced the
        staging table before the target was loaded from it.
        """

        staging = self._build_staging_layer()
        self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"DROP TABLE IF EXISTS {staging}"
        )
        frame.write.format("delta").mode("overwrite").saveAsTable(staging)
        self.staging_table_id = self._table_id(staging)
        return self.spark_session.table(staging)

    def _table_id(self, table_identifier: str) -> str | None:
        """The Delta table id of a table, or None when it does not exist."""

        try:
            row = self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
                f"DESCRIBE DETAIL {table_identifier}"
            ).first()
        except AnalysisException as error:
            if (error.getCondition() or "").startswith(_NOT_FOUND_CONDITIONS):
                return None
            raise
        return None if row is None or row["id"] is None else str(row["id"])

    # --------------------------------------------------------- maintenance

    def _maintain(self, table: Address) -> None:
        """Apply partition_columns, run optimize_command when enabled, then VACUUM."""

        self._enforce_partitioning(table)
        self._optimize_table(table)
        self._enforce_vacuum_on_table(table)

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
        self._fence.check_unfenced("vacuum")
        try:
            self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
                sqlQuery=f"VACUUM {table_identifier} RETAIN {vacuum_hours} HOURS"
            )
        except Exception as error:
            raise DataFlowError(
                LoadErrors.VACUUM_FAILED,
                cause=error,
                feed=self.feed_id,
                target=table_identifier,
                vacuum_hours=vacuum_hours,
            ) from error

    def _check_vacuum_retention(self) -> None:
        """Fail before loading when vacuum_hours is below Delta's safe minimum."""

        vacuum_hours = self.load_manifest.feed_meta.vacuum_hours
        if vacuum_hours < MIN_VACUUM_RETENTION_HOURS:
            raise DataFlowError(
                LoadErrors.VACUUM_RETENTION_TOO_SHORT,
                feed=self.feed_id,
                vacuum_hours=vacuum_hours,
                minimum=MIN_VACUUM_RETENTION_HOURS,
            )

    def _address_to_dataframe(self, table_address: Address) -> DataFrame:
        """Read source data from a catalog table."""
        table_identifier = table_address.table_identifier
        return self.spark_session.read.format(table_address.format).table(table_identifier)

    def _read_delta_version(self, table: Address) -> int:
        """Read the latest Delta table version, or -1 when it has none."""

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

    def _commit_metrics(self, table: Address, version: int) -> dict[str, str] | None:
        """The operation metrics of the commit with this version, or None if there is none."""

        row = (
            DeltaTable.forName(self.spark_session, table.table_identifier)
            .history()
            .where(F.col("version") == version)
            .select("operationMetrics")
            .first()
        )
        if row is None:
            return None
        return dict(cast(dict[str, str] | None, row["operationMetrics"]) or {})

    def _tagged_commit(
        self, table: Address, after: int, user_metadata: str
    ) -> tuple[int, dict[str, str]] | None:
        """The commit after version ``after`` whose userMetadata is ``user_metadata``.

        Returns its version and operation metrics, or None when no such commit exists
        (Delta skipped the write). Only the commits after ``after`` are read.
        """

        latest = self._read_delta_version(table)
        if latest <= after:
            return None
        row = (
            DeltaTable.forName(self.spark_session, table.table_identifier)
            .history(latest - after)
            .where((F.col("version") > after) & (F.col("userMetadata") == user_metadata))
            .select("version", "operationMetrics")
            .first()
        )
        if row is None:
            return None
        metrics = cast(dict[str, str] | None, row["operationMetrics"]) or {}
        return int(row["version"]), dict(metrics)

    def _last_commit(self, table: Address) -> tuple[int, dict[str, str]]:
        """Return the latest commit's version and operation metrics.

        The latest commit is not necessarily the one a load made (Delta skips empty
        commits, and auto compaction or another writer can commit after it), so load
        results are taken from ``_commit_metrics`` / ``_tagged_commit`` or from the
        metrics a MERGE returns instead.
        """

        row = (
            DeltaTable.forName(self.spark_session, table.table_identifier)
            .history(1)
            .select("version", "operationMetrics")
            .first()
        )
        if row is None:
            return -1, {}
        metrics = cast(dict[str, str] | None, row["operationMetrics"]) or {}
        return int(row["version"]), dict(metrics)

    def _optimize_table(self, table: Address) -> None:
        """Optimize the target Delta table."""

        optimize_command = self.load_manifest.feed_specs.optimize_command

        if optimize_command is None or not optimize_command.enabled:
            return

        if table.format.strip().lower() != "delta":
            raise ValueError(
                f"OPTIMIZE is only supported for Delta tables. Got format={table.format!r}."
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

        self._fence.check_unfenced("optimize")
        try:
            self.spark_session.sql(command)  # pyright: ignore[reportUnknownMemberType]
        except Exception as error:
            raise DataFlowError(
                LoadErrors.OPTIMIZE_FAILED,
                cause=error,
                feed=self.feed_id,
                target=table.table_identifier,
            ) from error

    def _enforce_partitioning(self, table: Address) -> None:
        """Enforce the configured partitioning on a Delta table.

        A change of partitioning rewrites the table with an overwrite that keeps
        its Delta table id and its table properties (CREATE OR REPLACE would
        drop both, and with them handuflow.sourceVersion).
        """

        if table.format.strip().lower() != "delta":
            raise ValueError(
                f"Partitioning is only supported for Delta tables. Got format={table.format}."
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
            raise ValueError(f"Unable to retrieve table details for {table_identifier}.")
        current_partition_columns = list(detail["partitionColumns"])
        # No partitioning change is required. Column names are compared the way
        # Spark resolves them (spark.sql.caseSensitive=false): ['Region'] is the
        # partition column 'region' that Delta reports.
        if [column.lower() for column in current_partition_columns] == [
            column.lower() for column in requested_partition_columns
        ]:
            return

        writer = (
            self.spark_session.table(table_identifier)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
        )
        if requested_partition_columns:
            writer = writer.partitionBy(*requested_partition_columns)
        if self._fence.lease is None:
            writer.saveAsTable(table_identifier)
        else:
            self._fence.commit(
                "partitioning",
                lambda write: writer.options(**write.options).saveAsTable(table_identifier),
            )

    # -------------------------------------------------------------- result

    def _result(
        self,
        started_at: datetime,
        *,
        mode: str,
        source_version: int | None,
        target_version: int | None,
        read: int = 0,
        inserted: int = 0,
        updated: int = 0,
        deleted: int = 0,
        written: int = 0,
    ) -> LoadResult:
        return LoadResult(
            success=True,
            load_type=self.LOAD_TYPE,
            started_at=started_at,
            completed_at=datetime.now(),
            records_read=read,
            records_written=written,
            records_updated=updated,
            records_inserted=inserted,
            records_deleted=deleted,
            source_version=source_version,
            target_version=target_version,
            load_mode=mode,
            **self._fence.result_fields(),
        )


def load_timestamp() -> datetime:
    """The load time: captured once per load, so every row a load writes has the same time."""

    return datetime.now(UTC)


def _sql_string(value: str) -> str:
    return value.replace("\\", "\\\\").replace("'", "\\'")
