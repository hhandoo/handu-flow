"""SQL text the load strategies build from configuration (no Spark needed).

Regression for QA defects C10 (load_strategy/base.py SQL part), C47 and C16 (fixed):
configured names and values are always one quoted identifier or one string literal,
and a custom selection that starts like a statement is recognised before it runs.
"""

from __future__ import annotations

import pytest

from handuflow.data_flow_manager.load_strategy.base import (
    _first_word,
    _sql_literal,
    _starts_like_a_statement,
    _strip_statement_end,
    quote,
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
