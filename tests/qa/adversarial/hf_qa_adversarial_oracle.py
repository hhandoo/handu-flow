"""Independent oracle of the QA area ``adversarial`` (tests/qa/adversarial).

Nothing here calls handu-flow's hashing, change-set reduction, merge or metadata code to
build an expected result. Expected results come from:

- source snapshots read with Delta time travel (``versionAsOf``) through a plain Spark
  projection that keeps every value exact (``read_rows``);
- a plain-Python re-statement of the documented ``__x_row_hash`` (docs/load-types.md,
  "Metadata columns": "SHA-256 of the row's business columns ... in sorted column-name
  order, serialized with to_json"). ``doc_row_hash`` writes the JSON text that ``to_json``
  documents for each Spark type (Jackson's escaping, Java's number formatting, ISO dates
  and UTC timestamps with microseconds, base64 binary, struct fields in declared order with
  null fields left out, map entries in stored order) and hashes it with ``hashlib``;
- ``DESCRIBE HISTORY`` / ``SHOW TBLPROPERTIES`` read with Spark SQL.

Exact value comparison (``exact``) keeps what the shared ``normalize`` collapses:
``-0.0`` differs from ``0.0``, a NaN is a NaN, decimals keep their scale, bytes are bytes.
"""

from __future__ import annotations

import base64
import datetime as dt
import hashlib
import math
import struct
from collections import Counter
from collections.abc import Iterable, Sequence
from decimal import Decimal
from typing import Any

from hf_qa_helpers import World, history_operations, latest_version, table_property
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

UTC = dt.UTC
EPOCH = dt.datetime(1970, 1, 1, tzinfo=UTC)

RUN_ID = "__x_run_id"
ROW_HASH = "__x_row_hash"
LOAD_TYPE_COLUMN = "__x_load_type"
INGESTION_DATE = "__x_ingestion_date"
SOURCE_VERSION = "__x_source_version"
METADATA_COLUMNS = (RUN_ID, ROW_HASH, LOAD_TYPE_COLUMN, INGESTION_DATE, SOURCE_VERSION)
VALID_FROM = "__x_valid_from"
VALID_TO = "__x_valid_to"
IS_CURRENT = "__x_is_current"
IS_DELETED = "__x_is_deleted"
SCD2_COLUMNS = (VALID_FROM, VALID_TO, IS_CURRENT, IS_DELETED)

# docs/load-types.md "Error codes" and docs/ERROR_CODES.md.
ENFORCE_SCHEMA_MISMATCH = "HF-LOAD-005"
SCHEMA_CHANGE_INCOMPATIBLE = "HF-LOAD-019"
NULL_KEY = "HF-LOAD-017"
DUPLICATE_KEY = "HF-LOAD-018"

LOAD_TYPES = ("FULL_LOAD", "APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2")
KEYED_TYPES = ("INCREMENTAL_CDC", "SCD_TYPE_2")
CHANGE_FEED_TYPES = ("APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2")

#: Delta operations a load's maintenance step may add (docs: step 8).
MAINTENANCE_OPERATIONS = frozenset({"VACUUM START", "VACUUM END", "OPTIMIZE"})


def utc(*args: int) -> dt.datetime:
    return dt.datetime(*args, tzinfo=UTC)  # type: ignore[misc]


def micros(value: dt.datetime) -> int:
    """Microseconds since the epoch of an aware datetime (exact integer arithmetic)."""

    delta = value - EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


# ------------------------------------------------------------------------------ reads


class MapPairs(list):  # noqa: FURB189 - a list subclass that marks a projected map
    """A MAP value as its (key, value) pairs in stored order."""


def _projection(schema: T.StructType, columns: Sequence[str]) -> list[Any]:
    """Columns that collect to exact Python values.

    Top-level TIMESTAMP becomes ``unix_micros`` (independent of the session and Python
    time zones); a top-level MAP becomes ``struct(keys, values)`` so the stored entry
    order survives the trip to Python.
    """

    by_name = {f.name: f for f in schema.fields}
    projected: list[Any] = []
    for name in columns:
        data_type = by_name[name].dataType
        ref = F.col(f"`{name}`")
        if isinstance(data_type, T.TimestampType):
            projected.append(F.unix_micros(ref).alias(name))
        elif isinstance(data_type, T.MapType):
            projected.append(
                F.when(ref.isNull(), F.lit(None))
                .otherwise(F.struct(F.map_keys(ref).alias("k"), F.map_values(ref).alias("v")))
                .alias(name)
            )
        else:
            projected.append(ref)
    return projected


def location(spark: SparkSession, table: str) -> str:
    return spark.sql(f"DESCRIBE DETAIL {table}").first()["location"]


def frame_of(spark: SparkSession, table: str, version: int | None = None) -> DataFrame:
    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    return reader.load(location(spark, table))


def read_rows(
    spark: SparkSession,
    table: str,
    version: int | None = None,
    columns: Sequence[str] | None = None,
    where: str | None = None,
) -> list[dict[str, Any]]:
    """Rows of a Delta table (time travel when ``version`` is given), exact values."""

    frame = frame_of(spark, table, version)
    if where:
        frame = frame.where(where)
    names = list(columns) if columns is not None else list(frame.columns)
    rows = frame.select(*_projection(frame.schema, names)).collect()
    out: list[dict[str, Any]] = []
    for row in rows:
        item = row.asDict(recursive=False)
        for name in names:
            value = item[name]
            if isinstance(frame.schema[name].dataType, T.MapType) and value is not None:
                item[name] = MapPairs(zip(value["k"], value["v"], strict=True))
        out.append(item)
    return out


def schema_of(spark: SparkSession, table: str, version: int | None = None) -> T.StructType:
    return frame_of(spark, table, version).schema


def business(columns: Iterable[str]) -> list[str]:
    return [c for c in columns if not c.startswith("__x_")]


# ------------------------------------------------------------------------------ exact


def exact(value: Any) -> Any:
    """A hashable form that keeps every distinction Spark keeps (-0.0, NaN, scale, bytes)."""

    if value is None:
        return None
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, float):
        if math.isnan(value):
            return ("float", "NaN")
        return ("float", value.hex())
    if isinstance(value, Decimal):
        return ("dec", str(value))
    if isinstance(value, (bytes, bytearray)):
        return ("bin", bytes(value))
    if isinstance(value, MapPairs):
        # a projected map: compared as a set of entries (entry order is not data)
        return ("map", tuple(sorted((repr(exact(k)), repr(exact(v))) for k, v in value)))
    if isinstance(value, dict):
        return ("map", tuple(sorted((repr(exact(k)), repr(exact(v))) for k, v in value.items())))
    if hasattr(value, "asDict"):
        return ("row", tuple((k, exact(v)) for k, v in value.asDict(recursive=False).items()))
    if isinstance(value, (list, tuple)):
        return ("seq", tuple(exact(v) for v in value))
    return value


def row_key(row: dict[str, Any], columns: Sequence[str]) -> tuple[Any, ...]:
    return tuple(exact(row.get(name)) for name in columns)


def assert_exact_rows(
    expected: Iterable[dict[str, Any]],
    actual: Iterable[dict[str, Any]],
    columns: Sequence[str],
    *,
    label: str = "",
) -> None:
    """Multiset equality on ``columns`` with exact values; a readable diff on failure."""

    expected_counter = Counter(row_key(row, columns) for row in expected)
    actual_counter = Counter(row_key(row, columns) for row in actual)
    if expected_counter == actual_counter:
        return
    missing = expected_counter - actual_counter
    unexpected = actual_counter - expected_counter

    def short(items: Iterable[Any]) -> list[str]:
        return [repr(item)[:400] for item in list(items)[:6]]

    raise AssertionError(
        f"{label} rows differ on columns {list(columns)}:\n"
        f"  expected {sum(expected_counter.values())} rows, got {sum(actual_counter.values())}\n"
        f"  missing from actual ({sum(missing.values())}): {short(missing.items())}\n"
        f"  unexpected in actual ({sum(unexpected.values())}): {short(unexpected.items())}"
    )


def assert_types_match(
    source: T.StructType, target: T.StructType, columns: Sequence[str], *, label: str = ""
) -> None:
    """Every business column has the source's exact type in the target.

    ``simpleString`` keeps decimal precision/scale, TIMESTAMP vs TIMESTAMP_NTZ and the
    nested field names and types; it leaves out nullability, which Delta may relax.
    """

    src = {f.name: f.dataType.simpleString() for f in source.fields}
    tgt = {f.name: f.dataType.simpleString() for f in target.fields}
    diffs = {c: (src.get(c), tgt.get(c)) for c in columns if src.get(c) != tgt.get(c)}
    assert not diffs, f"{label} column types differ (source, target): {diffs}"


def assert_unique_keys(rows: Iterable[dict[str, Any]], key: Sequence[str], label: str = "") -> None:
    counts = Counter(row_key(row, key) for row in rows)
    dupes = {k: n for k, n in counts.items() if n > 1}
    assert not dupes, f"{label} duplicate keys: {list(dupes.items())[:5]}"


def data_operations(spark: SparkSession, table: str, after: int = -1) -> list[str]:
    """Delta operations after version ``after``, without maintenance commits."""

    return [
        op
        for version, op in history_operations(spark, table)
        if version > after and op not in MAINTENANCE_OPERATIONS
    ]


# ------------------------------------------------------------------------------ to_json


def _java_number(digits: str, exponent: int, negative: bool) -> str:
    """Java's Double/Float.toString layout for shortest ``digits`` x 10^``exponent``.

    ``digits`` has no leading zeros; the value is 0.d1d2d3... x 10^exponent, i.e. the
    decimal point sits after ``exponent`` digits. Java writes plain notation for
    10^-3 <= |x| < 10^7 and computerized scientific notation (d.dddE<n>) otherwise.
    """

    sign = "-" if negative else ""
    if -3 < exponent <= 7:
        if exponent <= 0:
            return f"{sign}0.{'0' * (-exponent)}{digits}"
        whole = digits[:exponent].ljust(exponent, "0")
        frac = digits[exponent:] or "0"
        return f"{sign}{whole}.{frac}"
    mantissa = digits[0] + "." + (digits[1:] or "0")
    return f"{sign}{mantissa}E{exponent - 1}"


def _shortest_digits(text: str) -> tuple[str, int]:
    """Digits and decimal exponent of a shortest round-trip decimal string."""

    value = Decimal(text)
    sign, digit_tuple, exp = value.as_tuple()
    digits = "".join(str(d) for d in digit_tuple).lstrip("0") or "0"
    stripped = digits.rstrip("0")
    exp_adjust = len(digits) - len(stripped)
    digits = stripped or "0"
    # value = int(digits) * 10^(exp + exp_adjust); as 0.digits x 10^point:
    point = len(digits) + int(exp) + exp_adjust
    return digits, point


def java_double(value: float) -> str:
    if value == 0.0:
        return "-0.0" if math.copysign(1.0, value) < 0 else "0.0"
    # JDK 19+ Double.toString prints the shortest digits that round-trip, as repr does.
    digits, point = _shortest_digits(repr(abs(value)))
    return _java_number(digits, point, value < 0)


def java_float(value: float) -> str:
    if value == 0.0:
        return "-0.0" if math.copysign(1.0, value) < 0 else "0.0"
    target = struct.unpack("f", struct.pack("f", value))[0]
    text = repr(abs(target))
    for precision in range(1, 10):
        candidate = f"{abs(target):.{precision}g}"
        try:
            packed = struct.pack("f", float(candidate))
        except OverflowError:  # rounded past FLOAT's largest value
            continue
        if struct.unpack("f", packed)[0] == abs(target):
            text = candidate
            break
    digits, point = _shortest_digits(text)
    return _java_number(digits, point, value < 0)


def java_decimal(value: Decimal) -> str:
    """java.math.BigDecimal.toString (Python's Decimal str uses the same rule)."""

    return str(value)


_SHORT_ESCAPES = {'"': '\\"', "\\": "\\\\", "\b": "\\b", "\t": "\\t", "\n": "\\n", "\f": "\\f"}
_SHORT_ESCAPES["\r"] = "\\r"


def jackson_string(text: str) -> str:
    """A JSON string as Jackson writes it: short escapes, other controls as uppercase \\u00XX."""

    out = ['"']
    for ch in text:
        if ch in _SHORT_ESCAPES:
            out.append(_SHORT_ESCAPES[ch])
        elif ord(ch) < 0x20:
            out.append(f"\\u{ord(ch):04X}")
        else:
            out.append(ch)
    out.append('"')
    return "".join(out)


def _ts_text(value: int) -> str:
    moment = EPOCH + dt.timedelta(microseconds=value)
    return _iso(moment.replace(tzinfo=None)) + "Z"


def _iso(value: dt.datetime | dt.date) -> str:
    year = f"{value.year:04d}"
    if isinstance(value, dt.datetime):
        return f"{year}-{value:%m-%dT%H:%M:%S}.{value.microsecond:06d}"
    return f"{year}-{value:%m-%d}"


def json_value(value: Any, data_type: T.DataType, *, top_level_ts_micros: bool = False) -> str:
    """The to_json text of one non-null value of ``data_type``."""

    if isinstance(data_type, T.StringType):
        return jackson_string(value)
    if isinstance(data_type, T.BooleanType):
        return "true" if value else "false"
    if isinstance(data_type, (T.ByteType, T.ShortType, T.IntegerType, T.LongType)):
        return str(int(value))
    if isinstance(data_type, T.DoubleType):
        if math.isnan(value):
            return '"NaN"'
        if math.isinf(value):
            return '"Infinity"' if value > 0 else '"-Infinity"'
        return java_double(value)
    if isinstance(data_type, T.FloatType):
        if math.isnan(value):
            return '"NaN"'
        if math.isinf(value):
            return '"Infinity"' if value > 0 else '"-Infinity"'
        return java_float(value)
    if isinstance(data_type, T.DecimalType):
        return java_decimal(value)
    if isinstance(data_type, T.DateType):
        return f'"{_iso(value)}"'
    if isinstance(data_type, T.TimestampNTZType):
        return f'"{_iso(value)}"'
    if isinstance(data_type, T.TimestampType):
        if top_level_ts_micros:
            return f'"{_ts_text(value)}"'
        return f'"{_ts_text(micros(value.astimezone(UTC)))}"'
    if isinstance(data_type, T.BinaryType):
        return '"' + base64.b64encode(bytes(value)).decode("ascii") + '"'
    if isinstance(data_type, T.ArrayType):
        items = [
            "null" if item is None else json_value(item, data_type.elementType) for item in value
        ]
        return "[" + ",".join(items) + "]"
    if isinstance(data_type, T.MapType):
        if not isinstance(data_type.keyType, T.StringType):
            raise TypeError("doc_row_hash: only MAP<STRING, ...> is modelled")
        pairs = list(value) if isinstance(value, MapPairs) else list(value.items())
        # "A MAP with other keys is written with its entries sorted by key": by its bytes.
        pairs.sort(key=lambda pair: pair[0].encode("utf-8"))
        items = [
            jackson_string(k) + ":" + ("null" if v is None else json_value(v, data_type.valueType))
            for k, v in pairs
        ]
        return "{" + ",".join(items) + "}"
    if isinstance(data_type, T.StructType):
        record = value.asDict(recursive=False) if hasattr(value, "asDict") else dict(value)
        items = [
            jackson_string(f.name) + ":" + json_value(record[f.name], f.dataType)
            for f in data_type.fields
            if record.get(f.name) is not None
        ]
        return "{" + ",".join(items) + "}"
    raise TypeError(f"doc_row_hash: type {data_type.simpleString()} is not modelled")


def doc_json(row: dict[str, Any], schema: T.StructType, columns: Sequence[str]) -> str:
    """docs/load-types.md "Metadata columns": the business columns in sorted column-name
    order, serialized with to_json (null fields left out). ``row`` comes from
    ``read_rows`` (top-level TIMESTAMP as micros, MAP as ordered pairs)."""

    by_name = {f.name: f for f in schema.fields}
    items: list[str] = []
    for name in sorted(columns):
        value = row.get(name)
        if value is None:
            continue
        items.append(
            jackson_string(name)
            + ":"
            + json_value(value, by_name[name].dataType, top_level_ts_micros=True)
        )
    return "{" + ",".join(items) + "}"


def doc_row_hash(row: dict[str, Any], schema: T.StructType, columns: Sequence[str]) -> str:
    return hashlib.sha256(doc_json(row, schema, columns).encode("utf-8")).hexdigest()


def assert_documented_hashes(
    source_rows: list[dict[str, Any]],
    source_schema: T.StructType,
    target_rows: list[dict[str, Any]],
    key: Sequence[str],
    columns: Sequence[str],
    *,
    label: str = "",
) -> None:
    """Each target row's __x_row_hash is the documented hash of the source row of its key."""

    expected = {row_key(row, key): doc_row_hash(row, source_schema, columns) for row in source_rows}
    wrong = []
    for row in target_rows:
        k = row_key(row, key)
        if expected.get(k) != row[ROW_HASH]:
            wrong.append((k, expected.get(k), row[ROW_HASH]))
    assert not wrong, f"{label} __x_row_hash differs from the documented hash: {wrong[:4]}"


# ------------------------------------------------------------------------------ source edits


def overwrite_identical(world: World, name: str = "src") -> int:
    """Rewrite the source with its own rows (one overwrite commit); return the new version."""

    table = world.src(name)
    path = location(world.spark, table)
    version = latest_version(world.spark, table)
    frame = world.spark.read.format("delta").option("versionAsOf", version).load(path)
    frame.write.format("delta").mode("overwrite").save(path)
    world.spark.sql(f"REFRESH TABLE {table}")
    return latest_version(world.spark, table)


def upsert_source(
    world: World, schema: str, rows: Sequence[tuple[Any, ...]], key: str = "id", name: str = "src"
) -> int:
    """One MERGE commit into the source: matched keys updated, new keys inserted."""

    from delta.tables import DeltaTable

    table = world.src(name)
    frame = world.spark.createDataFrame(list(rows), schema)
    (
        DeltaTable.forName(world.spark, table)
        .alias("t")
        .merge(frame.alias("s"), f"t.`{key}` = s.`{key}`")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    return latest_version(world.spark, table)


def progress(spark: SparkSession, table: str) -> tuple[str | None, str | None]:
    return (
        table_property(spark, table, "handuflow.loadType"),
        table_property(spark, table, "handuflow.sourceVersion"),
    )


def scd2_current(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    return [row for row in rows if row[IS_CURRENT]]
