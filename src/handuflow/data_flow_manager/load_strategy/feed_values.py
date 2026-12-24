"""Values Delta's change feed returns differently from the table.

The change feed converts every row to Java objects and back. Two kinds of value do not
survive that (measured for every DATE from year 1 to 2098 and for TIMESTAMPs over the same
range, in three time zones, with Delta 4.5):

* a STRING that is not valid UTF-8 comes back with U+FFFD for its invalid bytes;
* a DATE or a TIMESTAMP on 1582-10-05 .. 1582-10-14, days the hybrid Julian/Gregorian
  calendar does not have, comes back on 1582-10-15.

So two different values can look the same in the feed. The table itself holds them
exactly. ``may_be_altered`` finds the few rows that need their values from there.
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    CharType,
    DataType,
    DateType,
    MapType,
    StringType,
    StructType,
    TimestampType,
    VarcharType,
)

_REPLACEMENT = "\ufffd"
_FIRST_DATE, _LAST_DATE = "1582-10-05", "1582-10-15"
# 1582-10-04T00:00:00Z and 1582-10-17T00:00:00Z: the days above in every time zone.
_FIRST_MICROS, _END_MICROS = -12_220_243_200_000_000, -12_219_120_000_000_000


def may_be_altered(value: Column, data_type: DataType) -> Column | None:
    """Whether the feed may return ``value`` altered, or may have; None: never.

    The answer is the same for a value of the table and for what the feed returns for it.
    It is NULL for a NULL value.
    """

    if isinstance(data_type, (StringType, CharType, VarcharType)):
        return ~F.is_valid_utf8(value) | value.contains(_REPLACEMENT)
    if isinstance(data_type, DateType):
        return value.between(F.lit(_FIRST_DATE).cast("date"), F.lit(_LAST_DATE).cast("date"))
    if isinstance(data_type, TimestampType):
        micros = F.unix_micros(value)
        return (micros >= F.lit(_FIRST_MICROS)) & (micros < F.lit(_END_MICROS))
    if isinstance(data_type, ArrayType):
        return _any_element(value, data_type.elementType)
    if isinstance(data_type, MapType):
        return _any_of(
            [
                _any_element(F.map_keys(value), data_type.keyType),
                _any_element(F.map_values(value), data_type.valueType),
            ]
        )
    if isinstance(data_type, StructType):
        return _any_of(
            [
                may_be_altered(value.getField(field.name), field.dataType)
                for field in data_type.fields
            ]
        )
    return None


def _any_element(array: Column, element_type: DataType) -> Column | None:
    if may_be_altered(F.lit(None).cast(element_type), element_type) is None:
        return None

    def element(item: Column) -> Column:
        altered = may_be_altered(item, element_type)
        return F.coalesce(F.lit(False) if altered is None else altered, F.lit(False))

    return F.exists(array, element)


def _any_of(conditions: list[Column | None]) -> Column | None:
    known = [F.coalesce(item, F.lit(False)) for item in conditions if item is not None]
    if not known:
        return None
    result = known[0]
    for item in known[1:]:
        result = result | item
    return result


def any_altered(values: list[tuple[Column, DataType]]) -> Column:
    """Whether any of the values may be altered; never NULL."""

    condition = _any_of([may_be_altered(value, data_type) for value, data_type in values])
    return F.lit(False) if condition is None else condition


def feed_image(value: Column, data_type: DataType) -> Column:
    """A text or value that is the same for a value and for what the feed returns for it.

    Different values can have the same image (that is the point); a value the feed never
    alters is its own image.
    """

    if may_be_altered(F.lit(None).cast(data_type), data_type) is None:
        return value
    if isinstance(data_type, (StringType, CharType, VarcharType)):
        # Java and Spark can write a different number of U+FFFD for the same invalid bytes.
        return F.regexp_replace(F.make_valid_utf8(value), f"{_REPLACEMENT}+", _REPLACEMENT)
    if isinstance(data_type, DateType):
        altered = may_be_altered(value, data_type)
        assert altered is not None  # nosec B101 - for the type checker; a DATE always has one
        return F.when(altered, F.lit(_LAST_DATE).cast("date")).otherwise(value)
    if isinstance(data_type, TimestampType):
        altered = may_be_altered(value, data_type)
        assert altered is not None  # nosec B101 - for the type checker; as above
        return F.when(altered, F.timestamp_micros(F.lit(_FIRST_MICROS))).otherwise(value)
    if isinstance(data_type, ArrayType):
        element_type = data_type.elementType
        return F.transform(value, lambda item: feed_image(item, element_type))
    if isinstance(data_type, StructType):
        fields = [
            feed_image(value.getField(field.name), field.dataType).alias(field.name)
            for field in data_type.fields
        ]
        return F.when(value.isNotNull(), F.struct(*fields))
    if isinstance(data_type, MapType):
        key_type, value_type = data_type.keyType, data_type.valueType
        entry = F.transform(
            F.map_entries(value),
            lambda item: F.to_json(
                F.struct(
                    feed_image(item["key"], key_type).alias("key"),
                    feed_image(item["value"], value_type).alias("value"),
                )
            ),
        )
        return F.array_sort(entry)
    return value
