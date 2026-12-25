"""Values Delta's change feed returns differently from the table.

The change feed converts every row to Java objects and back. Three kinds of value do not
survive that (measured with Delta 4.5: every DATE from year 1 to 2098, TIMESTAMPs over the
same range, and the clock changes of every Java time zone):

* a STRING that is not valid UTF-8 comes back with U+FFFD for its invalid bytes;
* a DATE or a TIMESTAMP on 1582-10-05 .. 1582-10-14, days the hybrid Julian/Gregorian
  calendar does not have, comes back on 1582-10-15;
* a TIMESTAMP before 1900 in an hour (once, in Alaska, a day) that the clocks of the JVM's
  time zone went through twice comes back as the later one.

So two different values can look the same in the feed. The table itself holds them
exactly. ``any_altered`` finds the few rows that need their values from there, and
``feed_image`` finds a feed row's rows in the table.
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
    StructField,
    StructType,
    TimestampType,
    VarcharType,
)

from .base import canonical_value, col

_REPLACEMENT = "\ufffd"
_FEED_DATE = "1582-10-15"
# Days since 1970-01-01 of 1582-10-05, 1582-10-14 and 1582-10-15.
_FIRST_DAY, _LAST_DAY, _FEED_DAY = -141437, -141428, -141427
# 1900-01-01T00:00:00Z: every earlier TIMESTAMP is taken for altered. Which ones are
# depends on the time zone of each executor's JVM, which is not known here.
_END_MICROS = -2_208_988_800_000_000
# An altered one comes back later, but always before 01:00 of that day.
FEED_END_MICROS = _END_MICROS + 3_600_000_000


def _altered(value: Column, data_type: DataType, stored: bool) -> Column | None:
    """Whether the feed alters ``value`` (None: it never does this type; NULL: it is NULL).

    With ``stored``, ``value`` comes from the table. Without, it may come from the feed, and
    the question is whether it may have been altered: the answer is the same for a value of
    the table and for what the feed returns for it.
    """

    if isinstance(data_type, (StringType, CharType, VarcharType)):
        invalid = ~F.is_valid_utf8(value)
        return invalid if stored else invalid | value.contains(_REPLACEMENT)
    if isinstance(data_type, DateType):
        # As a number: Spark hands a comparison of the DATE itself down to the Parquet reader,
        # where these days become 1582-10-15, so it would skip the very files that hold them.
        last = _LAST_DAY if stored else _FEED_DAY
        return F.unix_date(value).between(F.lit(_FIRST_DAY), F.lit(last))
    if isinstance(data_type, TimestampType):
        return F.unix_micros(value) < F.lit(_END_MICROS if stored else FEED_END_MICROS)
    if isinstance(data_type, ArrayType):
        return _any_element(value, data_type.elementType, stored)
    if isinstance(data_type, MapType):
        return _any_of(
            [
                _any_element(F.map_keys(value), data_type.keyType, stored),
                _any_element(F.map_values(value), data_type.valueType, stored),
            ]
        )
    if isinstance(data_type, StructType):
        return _any_of(
            [
                _altered(value.getField(field.name), field.dataType, stored)
                for field in data_type.fields
            ]
        )
    return None


def _never_altered(data_type: DataType) -> bool:
    return _altered(F.lit(None).cast(data_type), data_type, False) is None


def _any_element(array: Column, element_type: DataType, stored: bool) -> Column | None:
    if _never_altered(element_type):
        return None

    def element(item: Column) -> Column:
        altered = _altered(item, element_type, stored)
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


def any_altered(values: list[tuple[Column, DataType]], *, stored: bool = False) -> Column:
    """Whether the feed alters any of the values (see ``_altered``); never NULL."""

    condition = _any_of([_altered(value, data_type, stored) for value, data_type in values])
    return F.lit(False) if condition is None else condition


def feed_image(value: Column, data_type: DataType) -> Column:
    """A text or value that is the same for a value and for what the feed returns for it.

    Different values can have the same image (that is the point); a value the feed never
    alters is its own image.
    """

    if _never_altered(data_type):
        return value
    if isinstance(data_type, (StringType, CharType, VarcharType)):
        # Java and Spark can write a different number of U+FFFD for the same invalid bytes.
        return F.regexp_replace(F.make_valid_utf8(value), f"{_REPLACEMENT}+", _REPLACEMENT)
    if isinstance(data_type, DateType | TimestampType):
        altered = _altered(value, data_type, False)
        assert altered is not None  # nosec B101 - for the type checker; these always have one
        if isinstance(data_type, DateType):
            same = F.lit(_FEED_DATE).cast("date")
        else:
            same = F.timestamp_micros(F.lit(_END_MICROS))
        return F.when(altered, same).otherwise(value)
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

        def entry(item: Column) -> Column:
            key = _image_text(item["key"], key_type).alias("key")
            whole = F.to_json(F.struct(key, _image_text(item["value"], value_type).alias("value")))
            altered = _altered(item["key"], key_type, False)
            # Two keys can become one in the feed, which then keeps one of the values: such a
            # key counts without its value, and once.
            return (
                whole
                if altered is None
                else F.when(altered, F.to_json(F.struct(key))).otherwise(whole)
            )

        return F.array_sort(F.array_distinct(F.transform(F.map_entries(value), entry)))
    return value


def _image_type(data_type: DataType) -> DataType:
    """The type of ``feed_image`` for a value of this type."""

    if _never_altered(data_type):
        return data_type
    if isinstance(data_type, MapType):
        return ArrayType(StringType())
    if isinstance(data_type, ArrayType):
        return ArrayType(_image_type(data_type.elementType))
    if isinstance(data_type, StructType):
        return StructType(
            [StructField(field.name, _image_type(field.dataType)) for field in data_type.fields]
        )
    return data_type


def _image_text(value: Column, data_type: DataType) -> Column:
    """``feed_image`` as a value whose to_json text depends on nothing else."""

    return canonical_value(feed_image(value, data_type), _image_type(data_type))


def feed_image_hash(fields: list[tuple[str, DataType]]) -> Column:
    """One text for the images of a row's columns, given by name."""

    images = [
        _image_text(col(name), data_type).alias(name.lower())
        for name, data_type in sorted(fields, key=lambda item: item[0].lower())
    ]
    return F.sha2(F.to_json(F.struct(*images), {"ignoreNullFields": "true"}), 256)
