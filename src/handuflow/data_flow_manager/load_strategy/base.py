"""Base class for handu-flow load strategies.

It holds what every load type shares (see docs/load-types.md): reading the
source, pinning its version, reading the target's ``handuflow.*`` properties,
the metadata columns, the staging table, recording progress, maintenance
(partitioning, OPTIMIZE, VACUUM) and the LoadResult.
"""

from __future__ import annotations

import functools
import operator
import os
import re
import uuid
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any, cast

from delta.tables import DeltaTable
from pyspark.errors import AnalysisException
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    CharType,
    DataType,
    DateType,
    MapType,
    StringType,
    StructType,
    TimestampType,
    VarcharType,
    VariantType,
)

from ...dataclasses.address import Address
from ...platform.configurator import ConfigurationContext
from ...platform.exceptions import DataFlowError, HanduflowError, LoadErrors
from ...platform.storage.path import StoragePath
from ...platform.storage.providers.local import LocalStorageProvider
from ..dataclass.enforce_schema import EnforceSchema
from ..dataclass.load_manifest import LoadManifest
from ..dataclass.load_result import LoadResult
from ..housekeeping import quiet_seconds
from ..lease import (
    FILE_SKIP_SETTINGS,
    SESSION_SETTINGS_LOCK,
    find_tagged_commit,
    is_commit_conflict,
    is_create_race,
    mirror_user_metadata,
    skips_files,
    strict_session,
)
from ..single_query import NotAQuery
from .fencing import TargetFence
from .selection import Selection, plan_selection

# Delta's default minimum VACUUM retention (delta.deletedFileRetentionDuration).
MIN_VACUUM_RETENTION_HOURS = 168

# A URI such as s3://bucket/x.sql or dbfs:/x.sql (two letters at least, so a
# Windows drive letter is not taken for a scheme).
_URI_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]+:")

# Spark error conditions that mean a table, or its namespace, does not exist.
_NOT_FOUND_CONDITIONS = ("TABLE_OR_VIEW_NOT_FOUND", "SCHEMA_NOT_FOUND")
_NO_SUCH_CATALOG_CONDITIONS = ("CATALOG_NOT_FOUND", "REQUIRES_SINGLE_PART_NAMESPACE")
# What DeltaTable.forName says about a missing table, a view and a table in another format.
_NOT_DELTA_CONDITION = "DELTA_MISSING_DELTA_TABLE"
# Commits read by the first look for one of the newest commits (then x4).
_FIRST_HISTORY_DEPTH = 16

# Target table properties.
LOAD_TYPE_PROPERTY = "handuflow.loadType"
SOURCE_VERSION_PROPERTY = "handuflow.sourceVersion"
SOURCE_TABLE_ID_PROPERTY = "handuflow.sourceTableId"
# What a custom_selection result depends on (selection.py); '' when the target was last
# loaded without one.
SELECTION_PROPERTY = "handuflow.selectionFingerprint"
# Its value when the target has to be loaded whatever the source and the query say.
SELECTION_UNKNOWN = "unknown"
# The Delta property VACUUM's retention comes from (see _enforce_vacuum_on_table).
DELETED_FILE_RETENTION_PROPERTY = "delta.deletedFileRetentionDuration"
# Delta requires deletedFileRetentionDuration <= logRetentionDuration.
LOG_RETENTION_PROPERTY = "delta.logRetentionDuration"
# Delta's default delta.logRetentionDuration (30 days), used when a table does not set it.
DEFAULT_LOG_RETENTION_HOURS = 720
# Session defaults Delta applies to the properties of a table it creates.
_DELTA_PROPERTY_DEFAULTS_PREFIX = "spark.databricks.delta.properties.defaults."

# The change a staged row of an incremental load carries.
CHANGE_COLUMN = "__x_change"
UPSERT = "upsert"
# CHANGE_COLUMN of a staged row that removes its key (else UPSERT).
DELETE_CHANGE = "delete"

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
# ignoreNullFields is pinned to Spark's default (true) so that the session
# setting spark.sql.jsonGenerator.ignoreNullFields cannot change the hash.
_HASH_JSON_OPTIONS = {
    "timeZone": "UTC",
    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
    "timestampNTZFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSS",
    "ignoreNullFields": "true",
}

_MICROS_PER_DAY = 86_400_000_000

# How many arrays or objects inside a VARIANT are opened to find the type of each element.
_VARIANT_LEVELS = 4

# Delta refuses these characters in the column names of a table without column mapping.
_MAPPED_NAME = re.compile(r"[ ,;{}()\n\t=]")
COLUMN_MAPPING_PROPERTY = "delta.columnMapping.mode"
CHANGE_FEED_PROPERTY = "delta.enableChangeDataFeed"
# 'true' on a target whose change data feed still has to be turned on (creation_properties).
CHANGE_FEED_PENDING_PROPERTY = "handuflow.changeDataFeedPending"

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


def row_hash(columns: list[str], schema: StructType) -> Column:
    """SHA-256 of the business columns, in sorted column-name order, as JSON.

    Sorting makes the hash independent of the column order, and to_json leaves
    out null fields, so a newly added column that is null does not change it.

    ``schema`` is the schema of the frame the columns come from. Values whose
    to_json text would depend on session settings or on JVM object identity are
    first rewritten (see ``_hash_value``) into values whose text does not; for
    every other value the text, and therefore the hash, is what to_json writes
    with Spark's default settings.
    """

    by_name = {field.name: field.dataType for field in schema.fields}
    lowered = {field.name.lower(): field.dataType for field in schema.fields}
    values: list[Column] = []
    for name in sorted(columns):
        data_type = by_name.get(name, lowered.get(name.lower()))
        value = col(name)
        canonical = None if data_type is None else _hash_value(value, data_type)
        values.append(value if canonical is None else canonical.alias(name))
    return F.sha2(F.to_json(F.struct(*values), _HASH_JSON_OPTIONS), 256)


def _hash_value(value: Column, data_type: DataType) -> Column | None:
    """A rewrite of ``value`` whose to_json text is a function of the value alone.

    Returns None when to_json already writes ``value`` deterministically and
    independently of the session, so the expression (and the hash) is unchanged.
    The rewrites keep the text to_json writes with Spark's default settings for
    every valid value, so existing hashes do not change:

    * DATE and TIMESTAMP become the text the default (CORRECTED) formatter
      writes, built from the proleptic Gregorian calendar fields, so
      spark.sql.legacy.timeParserPolicy=LEGACY cannot change it.
    * A STRING that is not valid UTF-8 (to_json would replace every invalid
      byte with U+FFFD, so different byte strings would collide) becomes its
      repaired text followed by U+FFFD and the hex of its bytes. Valid strings
      are unchanged, except one that itself is such a text of another string: it
      is written the same way, so no two strings share a text.
    * A MAP whose keys are BINARY, ARRAY or STRUCT (to_json would write the
      JVM object's identity, which differs on every read) becomes the array of
      its entries, sorted by key. Any other map keeps its shape, with its entries
      sorted by key: a map has no order, and Delta's change feed returns the
      entries in another order than the table holds them.
    * A VARIANT becomes its value together with the types it holds: '2020-01-01' as a
      string and as a date are two values, but to_json writes both the same.
    """

    if isinstance(data_type, VariantType):
        return F.when(
            value.isNotNull(),
            F.struct(_variant_types(value, _VARIANT_LEVELS).alias("type"), value.alias("value")),
        )

    if isinstance(data_type, (StringType, CharType, VarcharType)):
        marked = F.concat(F.make_valid_utf8(value), F.lit("\ufffd"), F.hex(value.cast("binary")))
        return F.when(F.is_valid_utf8(value) & ~_looks_marked(value), value).otherwise(marked)
    # format_string writes a null argument as "null": keep null values null.
    if isinstance(data_type, DateType):
        return F.when(value.isNotNull(), _date_text(value))
    if isinstance(data_type, TimestampType):
        return F.when(value.isNotNull(), _timestamp_text(value))
    if isinstance(data_type, ArrayType):
        element_type = data_type.elementType
        if not _needs_rewrite(element_type):
            return None
        return F.transform(value, lambda item: canonical_value(item, element_type))
    if isinstance(data_type, StructType):
        if not _needs_rewrite(data_type):
            return None
        fields = [
            canonical_value(value.getField(field.name), field.dataType).alias(field.name)
            for field in data_type.fields
        ]
        return F.when(value.isNotNull(), F.struct(*fields))
    if isinstance(data_type, MapType):
        key_type, value_type = data_type.keyType, data_type.valueType
        if isinstance(key_type, (BinaryType, ArrayType, StructType)):
            entries = F.array_sort(
                F.map_entries(value),
                lambda left, right: (
                    F.when(left["key"] < right["key"], F.lit(-1))
                    .when(left["key"] > right["key"], F.lit(1))
                    .otherwise(F.lit(0))
                ),
            )
            return F.transform(
                entries,
                lambda entry: F.struct(
                    canonical_value(entry["key"], key_type).alias("key"),
                    canonical_value(entry["value"], value_type).alias("value"),
                ),
            )
        rewritten = sorted_map(value)
        if _needs_rewrite(key_type):
            rewritten = F.transform_keys(rewritten, lambda key, _: canonical_value(key, key_type))
        if _needs_rewrite(value_type):
            rewritten = F.transform_values(
                rewritten, lambda _, item: canonical_value(item, value_type)
            )
        return rewritten
    return None


def _variant_types(value: Column, levels: int) -> Column:
    """The types a VARIANT holds, as text.

    schema_of_variant gives one type for all elements of an array, so the elements of a
    value with an array are looked at one by one, ``levels`` deep.
    """

    types = F.schema_of_variant(value)
    if levels == 0:
        return types
    elements = F.coalesce(
        F.try_variant_get(value, "$", "array<variant>"),
        F.map_values(F.try_variant_get(value, "$", "map<string,variant>")),
    )
    inner = F.transform(elements, lambda item: _variant_types(item, levels - 1))
    return F.when(
        types.contains("ARRAY<"), F.concat(types, F.lit("["), F.concat_ws("|", inner), F.lit("]"))
    ).otherwise(types)


def needs_column_mapping(data_type: DataType) -> bool:
    """Whether a column name, also a nested one, needs Delta's column mapping."""

    if isinstance(data_type, StructType):
        return any(
            _MAPPED_NAME.search(field_.name) is not None or needs_column_mapping(field_.dataType)
            for field_ in data_type.fields
        )
    if isinstance(data_type, ArrayType):
        return needs_column_mapping(data_type.elementType)
    if isinstance(data_type, MapType):
        return needs_column_mapping(data_type.keyType) or needs_column_mapping(data_type.valueType)
    return False


def creation_properties(spark: SparkSession, schema: StructType) -> dict[str, str]:
    """The Delta properties a new table needs to hold columns with these names.

    Delta does not create a table with column mapping and the change data feed from a query,
    so a session default that turns the feed on is overruled; ``_finish_creation`` turns it
    on for a target afterwards.
    """

    if not needs_column_mapping(schema):
        return {}
    properties = {COLUMN_MAPPING_PROPERTY: "name"}
    default = spark.conf.get(_DELTA_PROPERTY_DEFAULTS_PREFIX + "enableChangeDataFeed", "false")
    if str(default).strip().lower() == "true":
        properties |= {CHANGE_FEED_PROPERTY: "false", CHANGE_FEED_PENDING_PROPERTY: "true"}
    return properties


def partition_column(name: str) -> Column:
    """A partition column for DataFrameWriterV2.partitionedBy, which parses its name twice.

    Between the two, Spark quotes a name again only when it has a dot.
    ``DataFrameWriter.partitionBy`` parses a name once: it takes ``quote(name)``.
    """

    return col(name) if "." in name else col(quote(name))


def sorted_map(value: Column) -> Column:
    """A map with its entries in the order of their keys.

    A map that holds a key twice (Spark never writes one, another writer may) is kept as
    it is: Spark refuses to build it again.
    """

    entries = F.array_sort(
        F.map_entries(value),
        lambda left, right: (
            F.when(left["key"] < right["key"], F.lit(-1))
            .when(left["key"] > right["key"], F.lit(1))
            .otherwise(F.lit(0))
        ),
    )
    unique = F.size(F.array_distinct(F.map_keys(value))) == F.size(F.map_keys(value))
    return F.when(value.isNotNull() & unique, F.map_from_entries(entries)).otherwise(value)


def _needs_rewrite(data_type: DataType) -> bool:
    """Whether ``_hash_value`` rewrites values of this type (a function of the type only).

    Map keys of other atomic types (numbers, DATE, TIMESTAMP, ...) are written by
    to_json from their internal value, which is deterministic, so they are kept.
    """

    if isinstance(
        data_type, (StringType, CharType, VarcharType, DateType, TimestampType, VariantType)
    ):
        return True
    if isinstance(data_type, ArrayType):
        return _needs_rewrite(data_type.elementType)
    if isinstance(data_type, StructType):
        return any(_needs_rewrite(field.dataType) for field in data_type.fields)
    if isinstance(data_type, MapType):
        return True
    return False


def _looks_marked(value: Column) -> Column:
    """Whether a valid string is what ``_hash_value`` writes for some other string."""

    pattern = "(?s)^(.*)\ufffd((?:[0-9A-F]{2})+)\\z"
    hidden = F.unhex(F.regexp_extract(value, pattern, 2)).cast("string")
    return (
        value.contains("\ufffd")
        & value.rlike(pattern)
        & (F.make_valid_utf8(hidden) == F.regexp_extract(value, pattern, 1))
    )


def canonical_value(value: Column, data_type: DataType) -> Column:
    """The value ``row_hash`` serializes for ``value`` (see ``_hash_value``)."""

    canonical = _hash_value(value, data_type)
    return value if canonical is None else canonical


def _year_text(year: Column) -> Column:
    """A year as the default formatter writes it: 0000-9999, +10000, -0001."""

    return (
        F.when(year > 9999, F.concat(F.lit("+"), F.format_string("%d", year)))
        .when(year < 0, F.concat(F.lit("-"), F.format_string("%04d", -year)))
        .otherwise(F.format_string("%04d", year))
    )


def _date_text(value: Column) -> Column:
    """yyyy-MM-dd of a DATE, from its proleptic Gregorian fields."""

    return F.concat(
        _year_text(F.year(value)),
        F.format_string("-%02d-%02d", F.month(value), F.dayofmonth(value)),
    )


def _timestamp_text(value: Column) -> Column:
    """yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z' of a TIMESTAMP in UTC, from its epoch microseconds."""

    micros = F.unix_micros(value)
    day_length = F.lit(_MICROS_PER_DAY)
    of_day = F.pmod(micros, day_length)
    # Floor division without overflow or floating point: div truncates towards zero.
    days = F.call_function("div", micros, day_length) - F.when(
        (micros < 0) & (of_day != 0), F.lit(1)
    ).otherwise(F.lit(0))
    return F.concat(
        _date_text(F.date_from_unix_date(days.cast("int"))),
        F.format_string(
            "T%02d:%02d:%02d.%06dZ",
            F.call_function("div", of_day, F.lit(3_600_000_000)),
            F.pmod(F.call_function("div", of_day, F.lit(60_000_000)), F.lit(60)),
            F.pmod(F.call_function("div", of_day, F.lit(1_000_000)), F.lit(60)),
            F.pmod(of_day, F.lit(1_000_000)),
        ),
    )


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


# Message of the check that the staging rows a load reads are its own.
_FOREIGN_STAGING = "HF-LOAD-022: the staging table holds the change set of another run"


class TargetMoved(Exception):
    """Another run loaded the target (or replaced the staging table) during this load."""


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
        #: Tag, version and row count of this load's staging commit (see _write_staging).
        self.staged_commit: tuple[str, int, int] | None = None
        #: The run's lease on the target (C30); inactive without run leases.
        self._fence = TargetFence(
            configuration_context, load_manifest.target_address.table_identifier
        )

    def __init_subclass__(cls, **kwargs: Any) -> None:
        """Make every strategy's execute() report enforce_schema value failures.

        A value that enforce_schema cannot cast fails the first Spark job that reads
        it (see ``_apply_enforce_schema``), wherever in the load sequence that job
        is. The wrapper turns such a failure into ENFORCE_SCHEMA_MISMATCH.
        """

        super().__init_subclass__(**kwargs)
        execute = cls.__dict__.get("execute")
        if execute is not None and not getattr(execute, "_hf_reports_enforce_schema", False):
            setattr(cls, "execute", _reporting_enforce_schema(execute))  # noqa: B010

    @abstractmethod
    def execute(self) -> LoadResult:
        raise NotImplementedError

    def _enforce_schema_error(self, error: Exception) -> DataFlowError | None:
        """ENFORCE_SCHEMA_MISMATCH for a failure caused by an enforce_schema value check."""

        if (
            isinstance(error, HanduflowError)
            and error.code == LoadErrors.ENFORCE_SCHEMA_MISMATCH.code
        ):
            return None
        text = _error_chain_text(error)
        if _ENFORCE_SCHEMA_VALUE_MARKER not in text:
            return None
        columns = sorted(
            {name.replace("``", "`") for name in _ENFORCE_SCHEMA_VALUE_PATTERN.findall(text)}
        )
        return DataFlowError(
            LoadErrors.ENFORCE_SCHEMA_MISMATCH,
            cause=error,
            feed=self.feed_id,
            reason=(
                "the source holds NULL in a field enforce_schema declares with nullable: false"
                if _ENFORCE_SCHEMA_NULL_PATTERN.search(text)
                else "a source value cannot be cast to its enforce_schema type"
            ),
            columns=columns,
        )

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

        if table.format.lower() != "delta":
            return False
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

    @contextmanager
    def _session_settings(self, settings: dict[str, str]) -> Iterator[None]:
        """Change session settings for the block, then put the previous values back.

        Changes of all loads in the process are serialized (SESSION_SETTINGS_LOCK).
        """

        conf = self.spark_session.conf
        with SESSION_SETTINGS_LOCK:
            previous = {key: conf.get(key, None) for key in settings}
            try:
                for key, value in settings.items():
                    conf.set(key, value)
                yield
            except BaseException:
                # The block's own error is the one to report.
                for key, error in self._restore_settings(previous).items():
                    self.configuration_context.logging.logger.warning(
                        "Could not put the session setting %s back: %s", key, error
                    )
                raise
            for error in self._restore_settings(previous).values():
                raise error

    def _restore_settings(self, previous: dict[str, str | None]) -> dict[str, Exception]:
        """Put every setting back, also when one is refused; returns the refusals."""

        conf = self.spark_session.conf
        refused: dict[str, Exception] = {}
        for key, earlier in previous.items():
            try:
                if earlier is None:
                    conf.unset(key)
                else:
                    conf.set(key, earlier)
            except Exception as error:
                refused[key] = error
        return refused

    @contextmanager
    def _strict_file_reads(self) -> Iterator[None]:
        """Run the block with spark.sql.files.ignoreMissingFiles / ignoreCorruptFiles off.

        Nothing changes when both are already off (the default). Otherwise they are
        switched off for the whole session while the block runs: a read that must not
        silently lose rows (the source, its change feed, an older snapshot) fails instead.
        """

        if not skips_files(self.spark_session):
            yield
            return
        with self._session_settings(dict.fromkeys(FILE_SKIP_SETTINGS, "false")):
            yield

    def _generate_source_data_frame(self, version: int | None = None) -> DataFrame:
        """Generate the DataFrame of rows to load.

        Without custom selection this is the source table (at ``version`` when
        given); with it, the result of the feed's custom selection SQL, with the tables
        it names pinned (the source at ``version``) and kept in ``self._selection``. A
        configured enforce_schema is then applied in both cases.
        """
        self._selection: Selection | None = None
        custom_selection = self.load_manifest.feed_specs.custom_selection
        if custom_selection is None or not custom_selection.enabled:
            source_df = self._read_source_table(version)
        else:
            source_df = self._run_custom_selection(custom_selection.sql_file, version)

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

    def _run_custom_selection(self, sql_file: str | None, version: int | None = None) -> DataFrame:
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

        source = (
            self._describe_table(self.load_manifest.source_address)
            if version is not None and version >= 0
            else None
        )
        try:
            self._selection = plan_selection(
                self.spark_session,
                query,
                source=self.load_manifest.source_address.table_identifier,
                source_id=source.table_id if source is not None and source.is_delta else None,
                source_version=-1 if version is None else version,
            )
            return self._selection.frame
        except NotAQuery as error:
            raise DataFlowError(
                LoadErrors.CUSTOM_SELECTION_NOT_A_QUERY,
                feed=feed,
                sql_file=path.uri,
                starts_with=error.starts_with,
            ) from error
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
        A value that cannot be cast to its type ('x' or 3000000000 as an integer,
        99999999999.99 as decimal(10,2)) is never loaded as NULL or as a wrapped
        number, whatever spark.sql.ansi.enabled says: the Spark job that first reads
        it fails, and execute() reports ENFORCE_SCHEMA_MISMATCH.
        """

        struct = StructType.fromJson(self._to_spark_schema_json(schema))
        columns = [
            self._enforced_value(source_df, field.name, field.dataType).alias(field.name)
            for field in struct.fields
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

    def _enforced_value(self, source_df: DataFrame, name: str, data_type: DataType) -> Column:
        """The column cast to ``data_type``; a non-null value the cast turns into NULL fails.

        try_cast gives NULL instead of an error or a wrapped number for a value the
        type cannot hold. A cast that try_cast does not allow at all (only allowed
        with spark.sql.ansi.enabled=false) keeps the plain cast; it too fails when a
        non-null value becomes NULL.
        """

        source = col(name)
        cast_value = source.try_cast(data_type)
        try:
            source_df.select(cast_value).schema  # noqa: B018 - analysis only, no job
        except AnalysisException:
            cast_value = source.cast(data_type)
        message = (
            f"{_ENFORCE_SCHEMA_VALUE_MARKER} column {quote(name)}: a value cannot be cast to "
            f"{data_type.simpleString()}"
        )
        return F.when(
            source.isNotNull() & cast_value.isNull(), F.raise_error(F.lit(message))
        ).otherwise(cast_value)

    def _refuse_enforced_nulls(self, frame: DataFrame) -> DataFrame:
        """``frame`` (rows about to be staged) with ``nullable: false`` of enforce_schema enforced.

        The Spark job that writes a NULL to such a field fails, and execute() reports
        ENFORCE_SCHEMA_MISMATCH; the target is not written yet. A row that only says which
        key was deleted in the source is not loaded, so its values are not checked.
        """

        schema = self.load_manifest.feed_specs.enforce_schema
        fields = schema.fields if schema is not None else []
        required = {item.name.lower() for item in fields if not item.nullable}
        if not required:
            return frame
        loaded = (
            ~F.col(CHANGE_COLUMN).eqNullSafe(F.lit(DELETE_CHANGE))
            if CHANGE_COLUMN in frame.columns
            else F.lit(True)
        )
        columns: list[Column] = []
        for field_ in frame.schema.fields:
            name = field_.name
            value = col(name)
            if name.lower() in required:
                message = (
                    f"{_ENFORCE_SCHEMA_VALUE_MARKER} column {quote(name)}: NULL is not allowed"
                )
                refused = F.raise_error(F.lit(message)).cast(field_.dataType)
                value = (
                    F.when(value.isNull() & loaded, refused)
                    .otherwise(value)
                    .alias(name, metadata=field_.metadata or {})
                )
            columns.append(value)
        return frame.select(*columns)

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
            row_hash(business_columns, frame.schema).alias(ROW_HASH_COLUMN),
            F.lit(self.LOAD_TYPE).alias(LOAD_TYPE_COLUMN),
            F.lit(load_time).cast("timestamp").alias(INGESTION_DATE_COLUMN),
            source_version.cast("bigint").alias(SOURCE_VERSION_COLUMN),
            *extra,
        )

    def _write_staging(self, frame: DataFrame) -> DataFrame:
        """Drop and rewrite this target's staging table with ``frame``; return the staged rows.

        The staging commit carries a tag of its own (``userMetadata``), so a load can
        tell its staging table from one another run wrote under the same name.
        """

        staging = self._build_staging_layer()
        self.staged_commit = None
        self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"DROP TABLE IF EXISTS {staging}"
        )
        tag = f"handuflow:staging:{self.configuration_context.run_id}:{uuid.uuid4()}"
        frame = _without_column_defaults(self._refuse_enforced_nulls(frame))
        writer = frame.write.format("delta").mode("overwrite").option("userMetadata", tag)
        writer = writer.options(**creation_properties(self.spark_session, frame.schema))
        try:
            # The scan of the source runs here: an unreadable source file fails the load.
            with self._strict_file_reads():
                writer.saveAsTable(staging)
        except Exception as error:
            if is_create_race(error) or is_commit_conflict(error):
                raise TargetMoved("another run wrote the staging table") from error
            raise
        version = self._staging_version(tag)
        if version is None:
            raise TargetMoved("another run replaced the staging table")
        session = strict_session(self.spark_session)
        try:
            rows = self._staged_rows(session, staging, version)
        except Exception as error:
            if self._staging_version(tag) is None:
                raise TargetMoved("another run replaced the staging table") from error
            raise
        self.staged_commit = (tag, version, rows)
        return self._read_staging(session)

    def _staged_rows(self, session: SparkSession, staging: str, version: int) -> int:
        """How many rows the staging commit wrote (the tag is checked again afterwards)."""

        history = self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"DESCRIBE HISTORY {staging}"
        )
        row = history.where(F.col("version") == version).select("operationMetrics").first()
        written = (row["operationMetrics"] or {}).get("numOutputRows") if row is not None else None
        if written is not None:
            return int(written)
        # Bandit B608 is suppressed: a quoted table identifier handu-flow built itself and an
        # int read from Delta's history; no user text.
        return session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"SELECT * FROM {staging} VERSION AS OF {version}"  # nosec B608
        ).count()

    def _read_staging(self, session: SparkSession) -> DataFrame:
        """The rows of this load's own staging commit, read in ``session``.

        The frame is pinned to that commit's version, so a later commit to the same
        table does not matter. A table dropped and recreated under the name is not
        covered by the pin (Delta may read the new log at the same path): the tag check
        finds one that came earlier, ``_owned_staging`` one that comes later.
        """

        if self.staged_commit is None:
            raise RuntimeError("the staging table is read before it is written")
        version = self.staged_commit[1]
        try:
            # Bandit B608 is suppressed: a quoted table identifier handu-flow built itself and an
            # int read from Delta's history; no user text.
            frame = session.sql(  # pyright: ignore[reportUnknownMemberType]
                f"SELECT * FROM {self.staging_identifier} VERSION AS OF {version}"  # nosec B608
            )
        except Exception as error:
            if self._staging_replaced(error):
                raise TargetMoved("another run replaced the staging table") from error
            raise
        self._check_staging_unchanged()
        return frame

    def _staging_version(self, tag: str) -> int | None:
        """The version of the staging commit with ``tag``; None when it is gone."""

        try:
            return find_tagged_commit(self.spark_session, self.staging_identifier, -1, tag)
        except Exception:
            if self._table_id(self.staging_identifier) is None:
                return None
            raise

    def _owned_staging(self, staged: DataFrame, load_time: datetime) -> DataFrame:
        """The staged rows, failing the reading job if any row belongs to another run.

        The staging table has one fixed name per target, so an overlapping run can
        drop and rewrite it between this run's staging write and its target load (a
        target that does not exist yet has no lease that would prevent it). Two checks
        are part of the query that writes the target, so a failure commits nothing:

        * every staged row carries this run's __x_run_id and load time;
        * the number of rows is the number this load staged, which finds a replacement
          without rows. The count reads the staging files themselves. Dropping the
          table removes them before a new one can exist, so the count and the rows
          cannot come from different tables without the query failing.
        """

        owned = (F.col(RUN_ID_COLUMN) == F.lit(self.configuration_context.run_id)) & (
            F.col(INGESTION_DATE_COLUMN) == F.lit(load_time).cast("timestamp")
        )
        foreign = F.raise_error(F.lit(_FOREIGN_STAGING))
        rows = staged.where(F.when(owned, F.lit(True)).otherwise(foreign))
        if self.staged_commit is None or not self.staged_commit[2]:
            return rows
        # Never a row: either the count is right, or reading it fails the query.
        count = rows.agg(F.count(F.lit(1)).alias("staged"))
        guard = count.where(
            F.when(F.col("staged") == F.lit(self.staged_commit[2]), F.lit(False)).otherwise(foreign)
        )
        return rows.unionByName(
            guard.select(
                *[F.lit(None).cast(item.dataType).alias(item.name) for item in staged.schema]
            )
        )

    def _check_partition_values(self, staged: DataFrame, partition_columns: list[str]) -> None:
        """PARTITION_VALUE_EMPTY when Delta would not store a partition value of a row to write.

        See ``_lost_partition_values``. Only rows that are written count, not the deletes
        of a change set.
        """

        lost = _lost_partition_values(staged, partition_columns)
        if not lost:
            return
        any_lost = functools.reduce(operator.or_, lost.values())
        if CHANGE_COLUMN in staged.columns:
            any_lost = any_lost & (F.col(CHANGE_COLUMN) == UPSERT)
        try:
            row = (
                staged.where(any_lost)
                .select(*[flag.alias(name) for name, flag in lost.items()])
                .first()
            )
        except Exception as error:
            if self._staging_replaced(error):
                raise TargetMoved("another run replaced the staging table") from error
            raise
        if row is not None:
            raise DataFlowError(
                LoadErrors.PARTITION_VALUE_EMPTY,
                feed=self.feed_id,
                target=self.load_manifest.target_address.table_identifier,
                columns=[name for name, flag in row.asDict().items() if flag],
            )

    def _finish_creation(self, target: Address, state: TableState | None) -> TableState | None:
        """Turn on the change data feed a new target could not be created with.

        Called after the creating commit, and for an existing target at the start of a load
        in case an earlier run stopped in between. Returns the state of the target.
        """

        if state is None or state.properties.get(CHANGE_FEED_PENDING_PROPERTY) != "true":
            return state
        self._set_table_properties(
            target, {CHANGE_FEED_PROPERTY: "true", CHANGE_FEED_PENDING_PROPERTY: "false"}
        )
        return self._describe_table(target)

    def _enable_column_mapping(self, target: str, schema: StructType) -> None:
        """Turn on column mapping for an existing target that gets a name which needs it.

        Delta refuses such a column otherwise, and never turns the mapping on by itself.
        One ALTER TABLE commit right before the data commit; a re-run finds it done.
        """

        if not needs_column_mapping(schema):
            return
        row = self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"DESCRIBE DETAIL {target}"
        ).first()
        properties = (row["properties"] if row is not None else None) or {}
        if properties.get(COLUMN_MAPPING_PROPERTY, "none").lower() != "none":
            return
        self.configuration_context.logging.logger.info(
            "Feed %s: a column name needs Delta's column mapping, so it is turned on for %s.",
            self.feed_id,
            target,
        )
        # ALTER cannot be fenced: check the run's lease right before it (C30).
        self._fence.check_unfenced("column mapping")
        self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
            f"ALTER TABLE {target} SET TBLPROPERTIES ('{COLUMN_MAPPING_PROPERTY}' = 'name')"
        )

    def _staging_replaced(self, error: BaseException) -> bool:
        """Whether a job failed because another run replaced this load's staging table."""

        if _FOREIGN_STAGING in _error_chain_text(error):
            return True
        if self.staged_commit is None:
            return False
        try:
            return self._staging_version(self.staged_commit[0]) is None
        except Exception:  # the job's own error is the one to report
            return False

    def _check_staging_unchanged(self) -> None:
        """Plan again when the staging table is no longer the one this load wrote."""

        if self.staged_commit is None:
            return
        if self._staging_version(self.staged_commit[0]) is None:
            raise TargetMoved("another run replaced the staging table")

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
            # Delta 4.5 ignores RETAIN n HOURS for n != 0 by default
            # (spark.databricks.delta.vacuum.retentionWindowIgnore.enabled) and uses
            # the table's delta.deletedFileRetentionDuration instead. The load records
            # vacuum_hours there with its progress (vacuum_retention_properties); a
            # table that does not hold it yet gets it here, so VACUUM keeps exactly
            # vacuum_hours of history with any Delta version.
            state = self._describe_table(table_address)
            wanted = self.vacuum_retention_properties(state)
            if state is not None and any(
                state.properties.get(key) != value for key, value in wanted.items()
            ):
                # An ALTER on the target: _set_table_properties checks the run's
                # lease right before it, like the progress ALTER (C30).
                self._set_table_properties(table_address, wanted)
            self.spark_session.sql(  # pyright: ignore[reportUnknownMemberType]
                sqlQuery=f"VACUUM {table_identifier} RETAIN {int(vacuum_hours)} HOURS"
            )
        except HanduflowError:
            # A lost lease (HF-LOAD-024) keeps its code; it is not a VACUUM failure.
            raise
        except Exception as error:
            raise DataFlowError(
                LoadErrors.VACUUM_FAILED,
                cause=error,
                feed=self.feed_id,
                target=table_identifier,
                vacuum_hours=vacuum_hours,
            ) from error

    def vacuum_retention_properties(self, state: TableState | None = None) -> dict[str, str]:
        """The Delta table properties that make VACUUM keep feed_meta.vacuum_hours of history.

        Strategies record them on the target together with their progress properties
        (in the same commit), so they cost no extra commit. Delta refuses a
        delta.deletedFileRetentionDuration longer than delta.logRetentionDuration
        (30 days unless the table sets it), so when vacuum_hours is longer than the
        target's log retention, delta.logRetentionDuration is raised to vacuum_hours
        in the same commit. A longer log retention is never shortened; it is restated
        in the same commit, because Delta 4.5 checks the pair only within one command.

        ``state`` is the target's DESCRIBE DETAIL; without it the target is described
        here (None when it does not exist yet).
        """

        hours = int(self.load_manifest.feed_meta.vacuum_hours)
        properties = {DELETED_FILE_RETENTION_PROPERTY: f"interval {hours} hours"}
        if state is None:
            state = self._describe_table(self.load_manifest.target_address)
        if state is not None:
            current = state.properties.get(LOG_RETENTION_PROPERTY)
        else:
            # A table created by this load gets Delta's session default, if one is set.
            current = self._session_conf(_DELTA_PROPERTY_DEFAULTS_PREFIX + "logRetentionDuration")
        log_hours = DEFAULT_LOG_RETENTION_HOURS if current is None else _interval_hours(current)
        if log_hours is None:
            # Not an interval this code reads: leave it to Delta, which checks it.
            self.configuration_context.logging.logger.warning(
                "Feed %s: cannot read %s = %r; it is left unchanged.",
                self.feed_id,
                LOG_RETENTION_PROPERTY,
                current,
            )
        elif log_hours < hours:
            properties[LOG_RETENTION_PROPERTY] = f"interval {hours} hours"
        elif current is not None:
            # Delta 4.5 checks a deletedFileRetentionDuration being set against the
            # logRetentionDuration set in the same command, or the 30-day default,
            # not against the table's own value, so that value is restated here.
            properties[LOG_RETENTION_PROPERTY] = current
        return properties

    def _session_conf(self, key: str) -> str | None:
        """A Spark session setting, or None when it is not set."""

        value = self.spark_session.conf.get(key, None)  # pyright: ignore[reportUnknownMemberType]
        return None if value is None else str(value)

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

    def _read_delta_version(self, table: Address) -> int:
        """Read the latest Delta table version, or -1 when there is no such Delta table.

        -1 is an answer (no table, a view, a table in another format) and decides what a
        load does. A history that could not be read (a store that did not answer, no
        permission) is not that answer: SOURCE_UNREADABLE for the source, the error itself
        for the target.
        """

        if table.format.lower() != "delta":
            return -1
        try:
            row = (
                DeltaTable.forName(self.spark_session, table.table_identifier)
                .history(1)
                .select("version")
                .first()
            )
        except Exception as error:
            if self._has_no_delta_table(table, error):
                return -1
            if table.table_identifier != self.load_manifest.source_address.table_identifier:
                raise
            raise DataFlowError(
                LoadErrors.SOURCE_UNREADABLE,
                feed=self.feed_id,
                source=table.table_identifier,
                cause=error,
            ) from error
        return -1 if row is None else int(row["version"])

    def _has_no_delta_table(self, table: Address, error: Exception) -> bool:
        """Whether ``error`` says that the name is no Delta table."""

        condition = (error.getCondition() or "") if isinstance(error, AnalysisException) else ""
        if condition.startswith((*_NOT_FOUND_CONDITIONS, _NOT_DELTA_CONDITION)):
            return True
        # A name in a catalog that does not exist fails without a condition.
        try:
            return not self.spark_session.catalog.tableExists(table.table_identifier)
        except Exception as exists_error:  # noqa: BLE001 - only decides what is reported
            if not isinstance(exists_error, AnalysisException):
                return False
            return (exists_error.getCondition() or "").startswith(_NO_SUCH_CATALOG_CONDITIONS)

    def _loaded_target_version(self) -> int | None:
        """The target's version for the report of a load that has succeeded already.

        None (logged) when it cannot be read: that does not undo the load.
        """

        # Every load writes a Delta table, whatever target.format says.
        target = replace(self.load_manifest.target_address, format="delta")
        try:
            return self._read_delta_version(target)
        except Exception as error:  # noqa: BLE001 - logged; the load is complete
            self.configuration_context.logging.logger.warning(
                "Feed %s: loaded, but the version of %s could not be read (%s: %s).",
                self.feed_id,
                target.table_identifier,
                type(error).__name__,
                error,
            )
            return None

    def _quiet_seconds(self, table: Address, after: int, upto: int) -> float | None:
        """See ``housekeeping.quiet_seconds``; None (changed) when the history cannot be read."""

        try:
            return quiet_seconds(
                DeltaTable.forName(self.spark_session, table.table_identifier), after, upto
            )
        except Exception as error:  # noqa: BLE001 - logged; taken for a change
            self.configuration_context.logging.logger.warning(
                "Feed %s: the history of %s could not be read (%s: %s); it is taken as changed.",
                self.feed_id,
                table.table_identifier,
                type(error).__name__,
                error,
            )
            return None

    def _commit_metrics(self, table: Address, version: int) -> dict[str, str] | None:
        """The operation metrics of the commit with this version, or None if there is none.

        The commit is one of the newest, so the history is read from its new end, deeper
        only while the commit is not among those read.
        """

        delta_table = DeltaTable.forName(self.spark_session, table.table_identifier)
        depth = _FIRST_HISTORY_DEPTH
        while True:
            rows = delta_table.history(depth).select("version", "operationMetrics").collect()
            for row in rows:
                if int(row["version"]) == version:
                    return dict(cast(dict[str, str] | None, row["operationMetrics"]) or {})
            if len(rows) < depth or min(int(row["version"]) for row in rows) <= version:
                return None
            depth *= 4

    def _tagged_commit(
        self, table: Address, after: int, user_metadata: str
    ) -> tuple[int, dict[str, str]] | None:
        """The commit after version ``after`` whose userMetadata is ``user_metadata``.

        Returns its version and operation metrics, or None when no such commit exists
        (Delta skipped the write).
        """

        version = find_tagged_commit(
            self.spark_session, table.table_identifier, after, user_metadata
        )
        if version is None:
            return None
        return version, self._commit_metrics(table, version) or {}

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

        # Every column is one quoted identifier and every value one string literal
        # (see _sql_literal), so no configured text can change the statement.
        if optimize_command.where:
            conditions = [
                f"{quote(str(column))} = {_sql_literal(str(value))}"
                for condition in optimize_command.where
                for column, value in condition.items()
            ]

            command += f" WHERE {' AND '.join(conditions)}"

        if optimize_command.zorder_by:
            columns = ", ".join(quote(str(column)) for column in optimize_command.zorder_by)

            command += f" ZORDER BY ({columns})"

        self._fence.check_unfenced("optimize")
        try:
            strict_session(self.spark_session).sql(command)  # pyright: ignore[reportUnknownMemberType]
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
        drop both, and with them handuflow.sourceVersion). Any failure is raised
        as PARTITIONING_FAILED, with the feed, the target and the columns. The commit
        is marked, so an APPEND_LOAD that reads this table does not take the rewritten
        rows for new ones.
        """

        try:
            self._apply_partitioning(table)
        except HanduflowError:
            raise
        except Exception as error:
            raise DataFlowError(
                LoadErrors.PARTITIONING_FAILED,
                cause=error,
                feed=self.feed_id,
                target=table.table_identifier,
                partition_columns=list(self.load_manifest.feed_specs.partition_columns),
            ) from error

    def _apply_partitioning(self, table: Address) -> None:
        """Rewrite the table with feed_specs.partition_columns when its partitioning differs."""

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

        frame = strict_session(self.spark_session).table(table_identifier)
        lost = _lost_partition_values(frame, requested_partition_columns)
        if lost and frame.where(functools.reduce(operator.or_, lost.values())).limit(1).count():
            raise ValueError(
                "a partition column holds an empty value (or the text "
                "__HIVE_DEFAULT_PARTITION__), which Delta would store as NULL, or text that is "
                "not valid UTF-8, whose bytes Delta would replace"
            )
        writer = frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        if requested_partition_columns:
            writer = writer.partitionBy(*[quote(name) for name in requested_partition_columns])
        if self._fence.lease is None:
            tag = mirror_user_metadata(self.configuration_context.run_id, None, rewrite=True)
            writer.option("userMetadata", tag).saveAsTable(table_identifier)
        else:
            self._fence.commit(
                "partitioning",
                lambda write: writer.options(**write.options).saveAsTable(table_identifier),
                rewrite=True,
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


# How Spark keeps a column's DEFAULT in the column's metadata.
_DEFAULT_KEYS = frozenset({"CURRENT_DEFAULT", "EXISTS_DEFAULT"})


def _without_column_defaults(frame: DataFrame) -> DataFrame:
    """``frame`` without the DEFAULTs its columns brought from the source table.

    A read of a table version keeps them in the schema, and Delta refuses to create a table
    with one unless the table has the allowColumnDefaults feature. Every row has its value
    already, and the default is a rule for writes to the source, not for its copies.
    """

    if not any(_DEFAULT_KEYS & field_.metadata.keys() for field_ in frame.schema.fields):
        return frame
    return frame.select(
        *[
            col(field_.name).alias(
                field_.name,
                metadata={k: v for k, v in field_.metadata.items() if k not in _DEFAULT_KEYS},
            )
            for field_ in frame.schema.fields
        ]
    )


def load_timestamp() -> datetime:
    """The load time: captured once per load, so every row a load writes has the same time."""

    return datetime.now(UTC)


def _sql_string(value: str) -> str:
    return value.replace("\\", "\\\\").replace("'", "\\'")


# Characters a plain '...' literal can hold with the same meaning under every parser
# setting: no quote or backslash (escapes, spark.sql.parser.escapedStringLiterals) and
# no $ (variable substitution, spark.sql.variable.substitute).
_INTERVAL_PART = re.compile(r"\s*([+-]?\d+(?:\.\d+)?)\s*([A-Za-z]+)")
_INTERVAL_UNIT_HOURS = {
    "week": 168.0,
    "day": 24.0,
    "hour": 1.0,
    "minute": 1 / 60,
    "second": 1 / 3600,
    "millisecond": 1 / 3_600_000,
    "microsecond": 1 / 3_600_000_000,
}


def _interval_hours(text: str) -> float | None:
    """Hours in a Delta duration property such as 'interval 30 days', or None if unreadable.

    Delta reads these properties as 'interval <n> <unit> ...' (the 'interval'
    keyword is optional) with units from weeks down to microseconds; months and
    years are not allowed there.
    """

    rest = text.strip()
    if rest.lower().startswith("interval"):
        rest = rest[len("interval") :]
    total = 0.0
    position = 0
    rest = rest.rstrip()
    if not rest.strip():
        return None
    while position < len(rest):
        match = _INTERVAL_PART.match(rest, position)
        if match is None:
            return None
        unit = match.group(2).lower()
        if unit.endswith("s"):
            unit = unit[:-1]
        if unit not in _INTERVAL_UNIT_HOURS:
            return None
        total += float(match.group(1)) * _INTERVAL_UNIT_HOURS[unit]
        position = match.end()
    return total


_PLAIN_LITERAL = re.compile(r"[A-Za-z0-9 _.,:;/+\-=@#%&*()\[\]{}<>!?~^|]*")


def _sql_literal(value: str) -> str:
    """A SQL string literal holding exactly ``value``.

    A value made only of plain characters (letters, digits, space and common
    punctuation, see _PLAIN_LITERAL) is written as ``'value'``, so the statement and
    the predicate Delta records in the table history read as written. Any other value
    is written as the hex of its UTF-8 bytes, cast to STRING: no quote, backslash,
    ``$`` or control character in the value can end the literal or change its meaning,
    whatever spark.sql.parser.escapedStringLiterals and spark.sql.variable.substitute
    say.
    """

    if _PLAIN_LITERAL.fullmatch(value):
        return f"'{value}'"
    return f"CAST(X'{value.encode('utf-8').hex().upper()}' AS STRING)"


# The message of the Spark error an enforce_schema value check raises; execute()
# turns any failure carrying it into ENFORCE_SCHEMA_MISMATCH.
_ENFORCE_SCHEMA_VALUE_MARKER = "HF_ENFORCE_SCHEMA_VALUE"
_ENFORCE_SCHEMA_NULL_PATTERN = re.compile(
    _ENFORCE_SCHEMA_VALUE_MARKER + r" column .+: NULL is not allowed"
)
_ENFORCE_SCHEMA_VALUE_PATTERN = re.compile(
    _ENFORCE_SCHEMA_VALUE_MARKER + r" column `((?:[^`]|``)*)`:"
)


def _reporting_enforce_schema(execute: Callable[[Any], LoadResult]) -> Callable[[Any], LoadResult]:
    """Wrap a strategy's execute() so an enforce_schema value failure is reported as such."""

    @functools.wraps(execute)
    def wrapper(self: LoadStrategy) -> LoadResult:
        try:
            return execute(self)
        except Exception as error:
            reported = self._enforce_schema_error(error)
            if reported is None:
                raise
            raise reported from error

    setattr(wrapper, "_hf_reports_enforce_schema", True)  # noqa: B010 - a function attribute
    return wrapper


def _error_chain_text(error: BaseException) -> str:
    """The text of an exception and of every exception it was raised from."""

    parts: list[str] = []
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        parts.append(str(current))
        cause = getattr(current, "cause", None)
        if isinstance(cause, BaseException) and id(cause) not in seen:
            parts.append(str(cause))
        current = current.__cause__ or current.__context__
    return "\n".join(parts)


# The values Delta stores as the null partition: the empty one, and the directory name
# that stands for NULL. Both were seen to read back as NULL (Delta 4.5.0).
_NULL_PARTITION_TEXTS = ("", "__HIVE_DEFAULT_PARTITION__")


def _lost_partition_values(frame: DataFrame, names: list[str]) -> dict[str, Column]:
    """For each column of ``names`` that can hold one: whether a row's value is not what Delta
    would store for it. Names are compared as Spark resolves them.

    Delta keeps a partition value as text in a path: the texts above become NULL, and bytes
    that are not valid UTF-8 become U+FFFD, so two different values would become one.
    """

    wanted = {name.lower() for name in names}
    lost: dict[str, Column] = {}
    for item in frame.schema.fields:
        if item.name.lower() in wanted and isinstance(
            item.dataType, (StringType, CharType, VarcharType, BinaryType)
        ):
            text = col(item.name).cast("string")
            # A NULL is stored as it is.
            lost[item.name] = F.coalesce(
                text.isin(*_NULL_PARTITION_TEXTS) | ~F.is_valid_utf8(text), F.lit(False)
            )
    return lost
