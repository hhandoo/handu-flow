"""SQL text the load strategies build from configuration (no Spark needed).

Regression for QA defects C10 (load_strategy/base.py SQL part), C47 and C16 (fixed):
configured names and values are always one quoted identifier or one string literal,
and a custom selection that starts like a statement is recognised before it runs.
"""

from __future__ import annotations

import time

import pytest

from handuflow.data_flow_manager.load_strategy.base import _interval_hours, _sql_literal, quote
from handuflow.data_flow_manager.single_query import (
    _first_word,
    _starts_like_a_statement,
    _strip_comments_after_statement_end,
    _strip_statement_end,
)


@pytest.mark.parametrize(
    "value",
    ["Cote d'Ivoire", "zz' OR '1'='1", "C:\\temp", "a\tb", "${x}", "caf\u00e9", "x\ny", "'"],
)
def test_sql_literal_is_hex_of_the_utf8_bytes(value: str) -> None:
    literal = _sql_literal(value)
    assert literal == f"CAST(X'{value.encode('utf-8').hex().upper()}' AS STRING)"
    inner = literal[len("CAST(X'") : -len("' AS STRING)")]
    assert all(ch in "0123456789ABCDEF" for ch in inner)
    assert bytes.fromhex(inner).decode("utf-8") == value


@pytest.mark.parametrize(
    "value", ["fr", "", "a", "2024-01-31", "EMEA-NEW", "a -- b", "x */ y", "a b/c.d"]
)
def test_sql_literal_of_a_plain_value_is_quoted_as_written(value: str) -> None:
    """A plain value reads as written, in the statement and in the Delta history."""

    assert _sql_literal(value) == f"'{value}'"


@pytest.mark.parametrize(
    ("name", "quoted"),
    [
        ("v", "`v`"),
        ("v`) --", "`v``) --`"),
        ("country` = 'zz' OR `country", "`country`` = 'zz' OR ``country`"),
    ],
)
def test_quote_doubles_backticks(name: str, quoted: str) -> None:
    assert quote(name) == quoted


@pytest.mark.parametrize(
    ("text", "statement"),
    [
        ("SELECT 1", False),
        ("  WITH x AS (SELECT 1) SELECT * FROM x;", False),
        ("(SELECT 1)", False),
        ("VALUES (1)", False),
        ("this is not sql", False),
        ("", False),
        ("DROP TABLE t", True),
        (" -- note\n/* block */ delete FROM t", True),
        ("((INSERT INTO t VALUES (1)))", True),
        ("CREATE OR REPLACE TEMPORARY VIEW v AS SELECT 1", True),
        ("set spark.sql.ansi.enabled = false;", True),
    ],
)
def test_statements_are_recognised_by_their_first_word(text: str, statement: bool) -> None:
    assert _starts_like_a_statement(_strip_statement_end(text)) is statement


def test_trailing_semicolons_are_removed() -> None:
    assert _strip_statement_end(" SELECT 1 ; ;\n") == "SELECT 1"
    assert _first_word("/* c */ (select 1)") == "select"


@pytest.mark.parametrize(
    ("text", "hours"),
    [
        ("interval 30 days", 720.0),
        ("30 days", 720.0),
        ("INTERVAL 1 WEEK", 168.0),
        ("interval 721 hours", 721.0),
        ("interval 1 day 12 hours", 36.0),
        ("interval 90 minutes", 1.5),
        ("  interval 3600 seconds ", 1.0),
    ],
)
def test_interval_hours_reads_delta_durations(text: str, hours: float) -> None:
    assert _interval_hours(text) == pytest.approx(hours)


@pytest.mark.parametrize("text", ["", "interval", "interval 1 month", "forever", "1 day x"])
def test_interval_hours_is_none_for_unreadable_durations(text: str) -> None:
    assert _interval_hours(text) is None


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("SELECT 1; -- note", "SELECT 1"),
        ("SELECT 1;\n-- one\n/* two */ ;  -- three\n", "SELECT 1"),
        ("SELECT 1 /* c */; /* end */", "SELECT 1 /* c */"),
        ("SELECT 1", None),
        ("SELECT ';' AS x", None),
    ],
)
def test_comments_after_the_statement_end_are_removed(text: str, expected: str | None) -> None:
    assert _strip_comments_after_statement_end(text) == expected


@pytest.mark.parametrize(
    "tail", [" " * 5000 + "DROP TABLE b", "/*a*/" * 2000 + "x", "--a\n" * 2000 + "x"]
)
def test_text_after_a_semicolon_is_checked_in_linear_time(tail: str) -> None:
    """The check once took twice as long for every blank after the ';' (hours at 40)."""

    started = time.perf_counter()
    assert _strip_comments_after_statement_end("SELECT 1;" + tail) is None
    assert time.perf_counter() - started < 2
