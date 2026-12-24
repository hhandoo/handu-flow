"""feed_specs.enforce_schema with adversarial values, with ANSI mode off and on.

docs/load-types.md "Schema changes in the source": "feed_specs.enforce_schema, when set,
selects and casts the change set to its fields before staging. It works the same way for
every load type." docs/ERROR_CODES.md: "HF-LOAD-005 ENFORCE_SCHEMA_MISMATCH: The source rows
do not match feed_specs.enforce_schema." A value the declared type cannot hold ('x' as an
INTEGER, 3000000000 as an INTEGER, 99999999999.99 as DECIMAL(10,2)) is a source row that does
not match enforce_schema: it must be reported, not loaded as NULL or as a wrapped number.
"""

from __future__ import annotations

from collections.abc import Callable
from decimal import Decimal

import pytest
from hf_qa_adversarial_data import (
    BIGINT_MAX,
    BIGINT_MIN,
    DEC18_MAX,
    DEC18_MIN,
    NFD_CAFE,
    NTZ_MAX,
    NTZ_MIN,
)
from hf_qa_adversarial_oracle import (
    ENFORCE_SCHEMA_MISMATCH,
    IS_CURRENT,
    LOAD_TYPES,
    assert_exact_rows,
    assert_types_match,
    read_rows,
    schema_of,
)
from hf_qa_helpers import World, latest_version
from pyspark.sql import types as T

from handuflow.data_flow_manager.dataclass.enforce_schema import EnforceSchema
from handuflow.data_flow_manager.dataclass.schema_field import SchemaField
from handuflow.platform.exceptions import HanduflowError

SetConf = Callable[[str, str | None], None]


def _schema(*fields: tuple[str, str]) -> EnforceSchema:
    return EnforceSchema(type="struct", fields=[SchemaField(name=n, type=t) for n, t in fields])


BAD_SCHEMA = "id BIGINT, code STRING, big BIGINT, amount DECIMAL(38,18)"
BAD_ROWS = [
    (1, "1", 1, Decimal("1.5")),
    (2, "x", 3_000_000_000, Decimal("99999999999.99")),  # not an int / int overflow / p>10
    (3, "2147483648", -1, Decimal("0")),  # INT overflow as text
]
BAD_ENFORCE = _schema(
    ("id", "long"), ("code", "integer"), ("big", "integer"), ("amount", "decimal(10,2)")
)


def _target_exists(world: World) -> bool:
    return world.spark.catalog.tableExists(world.tgt())


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_c50_ansi_off_enforce_schema_does_not_turn_bad_values_into_null(
    world: World, set_conf: SetConf, load_type: str
) -> None:
    """Regression for QA defect C50 (fixed). Docs quoted in the module docstring.

    spark.sql.ansi.enabled=false (the default of many managed runtimes). enforce_schema
    declares code INTEGER, big INTEGER and amount DECIMAL(10,2); the source holds 'x',
    '2147483648', 3000000000 and 99999999999.99. Non-ANSI casts turn them into NULL or
    wrap them (3000000000 -> -1294967296) without an error. Expected: the load fails with
    ENFORCE_SCHEMA_MISMATCH (HF-LOAD-005) and creates no target.
    """

    set_conf("spark.sql.ansi.enabled", "false")
    world.create_source(BAD_SCHEMA, BAD_ROWS)
    with pytest.raises(HanduflowError) as caught:
        world.load(load_type, enforce_schema=BAD_ENFORCE)
    assert caught.value.code == ENFORCE_SCHEMA_MISMATCH, caught.value
    assert not _target_exists(world), "bad values were loaded"


@pytest.mark.parametrize("load_type", ["FULL_LOAD", "INCREMENTAL_CDC"])
def test_ansi_on_enforce_schema_bad_value_is_reported_as_enforce_schema_mismatch(
    world: World, set_conf: SetConf, load_type: str
) -> None:
    """Regression for QA defect C50 (fixed) (ANSI on). Docs quoted in the module docstring.

    With ANSI on (the Spark 4 default) the same initial load must fail with the documented
    handu-flow error ENFORCE_SCHEMA_MISMATCH (HF-LOAD-005) and create no target, not with a
    raw Spark CAST_INVALID_INPUT / CAST_OVERFLOW exception from the staging write.
    """

    set_conf("spark.sql.ansi.enabled", "true")
    world.create_source(BAD_SCHEMA, BAD_ROWS)
    with pytest.raises(HanduflowError) as caught:
        world.load(load_type, enforce_schema=BAD_ENFORCE)
    assert caught.value.code == ENFORCE_SCHEMA_MISMATCH, caught.value
    assert not _target_exists(world)


def test_ansi_on_enforce_schema_bad_value_in_incremental_load_is_a_schema_mismatch(
    world: World, set_conf: SetConf
) -> None:
    """Regression for QA defect C50 (fixed) (ANSI on, incremental; related to C27). Docs quoted in the module
    docstring; docs/load-types.md "Preconditions": CHANGE_FEED_UNAVAILABLE means change data
    is not available ("not vacuumed, enabled in time") and its recovery is "drop the
    target".

    INCREMENTAL_CDC initial load of good rows; then a row with code 'x' is inserted. The
    next load must fail with ENFORCE_SCHEMA_MISMATCH and leave the target unchanged; it
    must not surface as a raw Spark CAST_INVALID_INPUT from the staging write, nor as
    CHANGE_FEED_UNAVAILABLE (whose advice, drop the target, would destroy history).
    """

    set_conf("spark.sql.ansi.enabled", "true")
    world.create_source(BAD_SCHEMA, [BAD_ROWS[0]])
    assert world.load("INCREMENTAL_CDC", enforce_schema=BAD_ENFORCE).success
    before = read_rows(world.spark, world.tgt())
    t1 = latest_version(world.spark, world.tgt())
    world.insert(BAD_SCHEMA, [(4, "x", 4, Decimal("4"))])
    with pytest.raises(HanduflowError) as caught:
        world.load("INCREMENTAL_CDC", enforce_schema=BAD_ENFORCE)
    assert caught.value.code == ENFORCE_SCHEMA_MISMATCH, caught.value
    assert latest_version(world.spark, world.tgt()) == t1
    assert_exact_rows(before, read_rows(world.spark, world.tgt()), list(before[0].keys()))


@pytest.mark.parametrize("load_type", ["INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_a_corrected_bad_value_loads_again_after_next_load_mode_snapshot_comparison(
    world: World, load_type: str
) -> None:
    """docs/load-types.md "Schema changes in the source", enforce_schema: the change feed
    keeps the bad value after the source was corrected, so the load keeps failing with
    HF-LOAD-005 until handuflow.nextLoadMode asks for a snapshot comparison, which then
    makes the current rows equal the source again.
    """

    enforce = _schema(("id", "long"), ("code", "integer"))
    world.create_source("id BIGINT, code STRING", [(1, "1")])
    assert world.load(load_type, enforce_schema=enforce).success
    world.insert("id BIGINT, code STRING", [(2, "x")])
    world.sql(f"UPDATE {world.src()} SET code = '2' WHERE id = 2")
    with pytest.raises(HanduflowError) as caught:
        world.load(load_type, enforce_schema=enforce)
    assert caught.value.code == ENFORCE_SCHEMA_MISMATCH, caught.value

    world.sql(
        f"ALTER TABLE {world.tgt()} SET TBLPROPERTIES "
        "('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')"
    )
    assert world.load(load_type, enforce_schema=enforce).success

    current = world.spark.table(world.tgt())
    if load_type == "SCD_TYPE_2":
        current = current.where(IS_CURRENT)
    assert sorted(tuple(r) for r in current.select("id", "code").collect()) == [(1, 1), (2, 2)]


EXACT_SCHEMA = (
    "id BIGINT, txt STRING, small INT, f FLOAT, dec DECIMAL(38,18), ntz TIMESTAMP_NTZ, "
    "bin BINARY, d DOUBLE, extra STRING"
)
EXACT_ROWS = [
    (1, NFD_CAFE, 2_147_483_647, 3.4028234663852886e38, DEC18_MAX, NTZ_MAX, b"\x00\xff", -0.0, "x"),
    (2, "", -2_147_483_648, -0.0, DEC18_MIN, NTZ_MIN, b"", float("nan"), None),
    (3, None, None, None, None, None, None, float("-inf"), "drop me"),
    (BIGINT_MAX, "max", 0, 1.1754943508222875e-38, Decimal("0E-18"), NTZ_MIN, None, 0.0, None),
    (BIGINT_MIN, "min", 1, 0.1, Decimal("1E-18"), NTZ_MAX, b"\x01", 5e-324, None),
]
EXACT_ENFORCE = _schema(
    ("id", "long"),
    ("txt", "string"),
    ("small", "long"),
    ("f", "double"),
    ("dec", "decimal(38,18)"),
    ("ntz", "timestamp_ntz"),
    ("bin", "binary"),
    ("d", "double"),
)
WIDENED = {"small": T.LongType(), "f": T.DoubleType()}


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_enforce_schema_keeps_exact_values_and_declared_types(world: World, load_type: str) -> None:
    """QA-REFUTES C50 for valid values. docs/load-types.md: enforce_schema "selects and casts
    the change set to its fields"; CONFIGURATION.md lists the types (long, double,
    decimal(p,s), timestamp_ntz, binary, ...).

    enforce_schema keeps 8 of 9 columns (drops extra), widens INT -> long and FLOAT ->
    double, and keeps DECIMAL(38,18), TIMESTAMP_NTZ, BINARY and DOUBLE. The target has the
    declared types, no 'extra' column, and exactly the source values (widenings are exact:
    every INT is a long, every FLOAT a double), including BIGINT limits as keys, -0.0, NaN,
    -Infinity, the smallest subnormal double and DECIMAL(38,18) limits.
    """

    spark = world.spark
    world.create_source(EXACT_SCHEMA, EXACT_ROWS)
    v = latest_version(spark, world.src())
    assert world.load(load_type, enforce_schema=EXACT_ENFORCE).success
    columns = [f.name for f in EXACT_ENFORCE.fields]
    target_schema = schema_of(spark, world.tgt())
    assert "extra" not in target_schema.fieldNames()
    for name, data_type in WIDENED.items():
        assert target_schema[name].dataType == data_type, (name, target_schema[name].dataType)
    source_schema = schema_of(spark, world.src(), v)
    assert_types_match(
        source_schema, target_schema, [c for c in columns if c not in WIDENED], label=load_type
    )
    rows = read_rows(spark, world.tgt())
    if load_type == "SCD_TYPE_2":
        rows = [r for r in rows if r[IS_CURRENT]]
    assert_exact_rows(read_rows(spark, world.src(), v), rows, columns, label=load_type)
