"""__x_row_hash: pinned values and independence from session settings.

Regression for QA defects C29 (ignoreNullFields), NEW-adversarial-1 (map keys whose
to_json text was a JVM identity), NEW-adversarial-2 (invalid UTF-8) and
NEW-adversarial-3 (spark.sql.legacy.timeParserPolicy), see docs/load-types.md
"Metadata columns".

``pinned_row_hashes.json`` holds the hashes the row hash gave, before these fixes, for
the rows of ``ROWS_SQL`` (whole rows, keyed by id, and single columns, keyed by
"id:column"). Every value there is deterministic, so the stored hash of an existing
target must not change: an upgrade would otherwise see every row as changed. The one
exception are the entries "5" and "5:mp": row 5 holds map('b', 1, 'a', 2), and a map is now
hashed with its entries sorted by key (C29), as '{"mp":{"a":2,"b":1}}'.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession

from handuflow.data_flow_manager.load_strategy.base import row_hash

PINNED: dict[str, str] = json.loads(
    (Path(__file__).with_name("pinned_row_hashes.json")).read_text(encoding="utf-8")
)

ROWS_SQL = """
SELECT * FROM VALUES
 (1, 'plain', 1, CAST(1 AS BIGINT), 1.5D, CAST(1.5 AS FLOAT), CAST(1.10 AS DECIMAL(10,2)), true,
  DATE'2024-02-29', TIMESTAMP'2024-02-29 12:34:56.123456', TIMESTAMP_NTZ'2024-02-29 12:34:56.123456',
  X'00FF10', array('a', NULL, 'c'), map('a', 1, 'b', 2), named_struct('x', 1, 'y', 'q', 'd', DATE'2020-01-01', 't', TIMESTAMP'2020-01-01 00:00:00.000001'),
  array(named_struct('k', 'v', 'n', CAST(NULL AS INT))), map(1, 'one', 2, 'two'), array(DATE'1970-01-01', DATE'1969-12-31'),
  map('ts', TIMESTAMP'1900-01-01 00:00:00'), 'caf\u00e9 "quoted" \\ back\nline\ttab'),
 (2, NULL, NULL, NULL, CAST('NaN' AS DOUBLE), CAST('-Infinity' AS FLOAT), NULL, false,
  DATE'0001-01-01', TIMESTAMP'0001-01-01 00:00:00', TIMESTAMP_NTZ'0001-01-01 00:00:00',
  X'', array(), map(), named_struct('x', CAST(NULL AS INT), 'y', CAST(NULL AS STRING), 'd', CAST(NULL AS DATE), 't', CAST(NULL AS TIMESTAMP)),
  array(), map(), array(),
  map('z', CAST(NULL AS TIMESTAMP)), ''),
 (3, '', -2147483648, -9223372036854775808, -0.0D, CAST(1e-7 AS FLOAT), CAST(-99999999.99 AS DECIMAL(10,2)), NULL,
  DATE'9999-12-31', TIMESTAMP'9999-12-31 23:59:59.999999', TIMESTAMP_NTZ'9999-12-31 23:59:59.999999',
  NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
 (4, '\u00a0', 0, 0, 1e21D, CAST(3.4028235e38 AS FLOAT), CAST(0 AS DECIMAL(10,2)), true,
  DATE'1582-10-04', TIMESTAMP'1582-10-04 23:59:59.5', TIMESTAMP_NTZ'1582-10-04 01:02:03',
  X'7F', array(NULL), map('k', NULL), named_struct('x', 5, 'y', '', 'd', DATE'1582-10-15', 't', TIMESTAMP'1582-10-15 00:00:00'),
  array(NULL), map(-1, NULL), array(NULL, DATE'1600-02-29'),
  map('a', TIMESTAMP'1969-12-31 23:59:59.999999'), 'null'),
 (5, 'e\u0301', 7, 7, 123456789.123D, CAST(0.1 AS FLOAT), CAST(12.30 AS DECIMAL(10,2)), false,
  DATE'1900-02-28', TIMESTAMP'1900-01-01 00:00:00.000001', TIMESTAMP_NTZ'1969-12-31 23:59:59.999999',
  X'DEADBEEF', array('\u0000', '\u001f'), map('b', 1, 'a', 2), named_struct('x', 0, 'y', 'z', 'd', DATE'1000-06-15', 't', TIMESTAMP'1000-06-15 12:00:00'),
  array(named_struct('k', CAST(NULL AS STRING), 'n', 3)), map(3, 'c'), array(DATE'0100-03-01'),
  map('q', TIMESTAMP'2038-01-19 03:14:07'), '\U0001f600 emoji'),
 (6, 'x', 1, 1, 1.0D, CAST(1 AS FLOAT), CAST(1 AS DECIMAL(10,2)), true,
  DATE'1970-01-01', TIMESTAMP'1970-01-01 00:00:00', TIMESTAMP_NTZ'1970-01-01 00:00:00',
  X'00', array(''), map('', 0), named_struct('x', 1, 'y', NULL, 'd', DATE'1583-01-01', 't', TIMESTAMP'1582-10-10 10:10:10.101010'),
  array(), map(), array(DATE'1582-10-10'),
  map('gap', TIMESTAMP'1582-10-12 00:00:00'), 'tail ')
AS t(id, s, i, l, d, f, dec, b, dt, ts, ntz, bin, arr, mp, st, arrst, mpint, arrdt, mpts, txt)
"""

#: Session settings that must not change any hash (each set alone, then all at once).
SETTINGS = {
    "ignoreNullFields": {"spark.sql.jsonGenerator.ignoreNullFields": "false"},
    "legacy-time-parser": {"spark.sql.legacy.timeParserPolicy": "LEGACY"},
    "ansi-off": {"spark.sql.ansi.enabled": "false"},
    "time-zone": {"spark.sql.session.timeZone": "Asia/Kolkata"},
    "all": {
        "spark.sql.jsonGenerator.ignoreNullFields": "false",
        "spark.sql.legacy.timeParserPolicy": "LEGACY",
        "spark.sql.ansi.enabled": "false",
        "spark.sql.session.timeZone": "America/Los_Angeles",
    },
}

_GUARDED = (
    "spark.sql.jsonGenerator.ignoreNullFields",
    "spark.sql.legacy.timeParserPolicy",
    "spark.sql.ansi.enabled",
    "spark.sql.session.timeZone",
)


@pytest.fixture
def session(spark: SparkSession) -> Iterator[SparkSession]:
    """The shared session in UTC; every setting a test changes is restored."""

    previous = {key: spark.conf.get(key, None) for key in _GUARDED}
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    yield spark
    for key, value in previous.items():
        if value is None:
            spark.conf.unset(key)
        else:
            spark.conf.set(key, value)


@pytest.fixture
def stored_rows(session: SparkSession, tmp_path: Path) -> str:
    """ROWS_SQL written to parquet in UTC (so the values do not depend on later settings)."""

    path = str(tmp_path / "rows")
    session.sql(ROWS_SQL).write.parquet(path)
    return path


def _hashes(frame: DataFrame) -> dict[str, str]:
    columns = [name for name in frame.columns if name != "id"]
    result = {
        str(row["id"]): row["h"]
        for row in frame.select("id", row_hash(columns, frame.schema).alias("h")).collect()
    }
    for name in columns:
        for row in frame.select("id", row_hash([name], frame.schema).alias("h")).collect():
            result[f"{row['id']}:{name}"] = row["h"]
    return result


def test_row_hashes_of_deterministic_values_are_unchanged(
    session: SparkSession, stored_rows: str
) -> None:
    """Every hash equals the value pinned before the fixes (default session settings)."""

    actual = _hashes(session.read.parquet(stored_rows))
    changed = {key: (PINNED[key], value) for key, value in actual.items() if PINNED[key] != value}
    assert set(actual) == set(PINNED)
    assert changed == {}


@pytest.mark.parametrize("label", sorted(SETTINGS))
def test_row_hashes_do_not_depend_on_session_settings(
    session: SparkSession, stored_rows: str, label: str
) -> None:
    """ignoreNullFields, timeParserPolicy, ANSI mode and the session time zone leave
    every hash as pinned (C29, NEW-adversarial-3)."""

    for key, value in SETTINGS[label].items():
        session.conf.set(key, value)
    actual = _hashes(session.read.parquet(stored_rows))
    changed = sorted(key for key, value in actual.items() if PINNED[key] != value)
    assert changed == []


def _hash_of(session: SparkSession, select: str) -> list[str]:
    frame = session.sql(select)
    columns = [name for name in frame.columns if name != "id"]
    rows = frame.select("id", row_hash(columns, frame.schema).alias("h")).orderBy("id")
    return [row["h"] for row in rows.collect()]


def test_gap_dates_hash_apart_under_the_legacy_time_parser(session: SparkSession) -> None:
    """1582-10-10 and 1582-10-12 are different days; LEGACY formatting wrote both as
    1582-10-15 (NEW-adversarial-3)."""

    session.conf.set("spark.sql.legacy.timeParserPolicy", "LEGACY")
    hashes = _hash_of(
        session,
        "SELECT * FROM VALUES (1, date_from_unix_date(-141428)), (2, date_from_unix_date(-141426)),"
        " (3, date_from_unix_date(-141427)) AS t(id, d)",
    )
    assert len(set(hashes)) == 3


def test_distinct_invalid_utf8_strings_hash_apart(session: SparkSession) -> None:
    """to_json writes every invalid UTF-8 sequence as U+FFFD, so 'caf\\xe9' and 'caf\\xe8'
    had one hash; now they differ, also nested in arrays, structs and map keys and
    values (NEW-adversarial-2). A valid string keeps its hash (see the pinned test)."""

    hashes = _hash_of(
        session,
        """SELECT id, s, array(s) AS a, named_struct('f', s) AS st, map(s, 1) AS mk,
             map('k', s) AS mv
           FROM VALUES (1, CAST(X'636166E9' AS STRING)), (2, CAST(X'636166E8' AS STRING)),
             (3, CAST(X'FF' AS STRING)), (4, CAST(X'FE' AS STRING)), (5, 'caf\\uFFFD')
           AS t(id, s)""",
    )
    assert len(set(hashes)) == 5


@pytest.mark.parametrize(
    "value",
    [
        "map(X'01', 1, X'02', 2)",
        "map(array('a', 'b'), 1)",
        "map(named_struct('x', 'p', 'y', 1), 1)",
        "map(array(X'0A'), map('k', 1))",
    ],
    ids=["binary", "array", "struct", "nested"],
)
def test_maps_with_non_string_keys_hash_by_value(
    session: SparkSession, tmp_path: Path, value: str
) -> None:
    """to_json wrote such a key as the JVM object's identity ("[B@6178a246"), different
    on every read (NEW-adversarial-1). Equal maps now hash alike, in one read, across
    reads, and whatever order the entries are stored in."""

    path = str(tmp_path / "maps")
    session.sql(
        f"SELECT id, {value} AS m FROM range(1, 4) UNION ALL "
        f"SELECT 4 AS id, map_from_arrays(reverse(map_keys({value})), "
        f"reverse(map_values({value}))) AS m"
    ).write.parquet(path)
    first = _hash_of(session, f"SELECT * FROM parquet.`{path}`")
    second = _hash_of(session, f"SELECT * FROM parquet.`{path}`")
    assert len(set(first)) == 1, first
    assert first == second
