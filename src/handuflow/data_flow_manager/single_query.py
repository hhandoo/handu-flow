"""User SQL that must be one read-only query (custom_selection, custom_check).

``spark.sql()`` runs a statement (INSERT, DROP, CREATE VIEW, ...) as soon as it is
called. Parsed as a subquery, the text can only be one query: any statement, or a second
statement after a semicolon, is a parse error and nothing runs. A query only builds a
lazy plan.
"""

from __future__ import annotations

import re

from pyspark.sql import DataFrame, SparkSession

# The alias of the subquery the text is parsed as.
_ALIAS = "hf_custom_query"

# The first words of Spark SQL statements that are not queries (DDL, DML, commands).
# Text starting with one is NotAQuery; any other text that is not a single query fails to
# parse as a subquery.
_STATEMENT_KEYWORDS = frozenset(
    {
        "add", "alter", "analyze", "begin", "cache", "call", "clear", "clone", "comment",
        "convert", "create", "declare", "delete", "desc", "describe", "drop", "execute",
        "explain", "fsck", "generate", "grant", "insert", "list", "load", "merge", "msck",
        "optimize", "refresh", "reorg", "repair", "replace", "reset", "restore", "revoke",
        "set", "show", "truncate", "uncache", "update", "use", "vacuum",
    }
)  # fmt: skip
_SQL_SKIP = re.compile(r"(\s+|--[^\n]*(\n|$)|/\*.*?\*/|\()", re.DOTALL)
_SQL_WORD = re.compile(r"[A-Za-z_]+")


def _strip_statement_end(query: str) -> str:
    """The query without surrounding blanks and trailing semicolons."""

    body = query.strip()
    while body.endswith(";"):
        body = body[:-1].rstrip()
    return body


# Possessive (*+), so text after a ';' that is no comment fails at once: with a plain * the
# time doubled with every blank.
_COMMENTS_AFTER_STATEMENT_END = re.compile(
    r";(?:\s+|--[^\n]*(?:\n|\Z)|/\*(?:(?!\*/).)*\*/)*+\Z", re.DOTALL
)


def _strip_comments_after_statement_end(query: str) -> str | None:
    """The query without a last ';' that only blanks and comments follow, or None if none.

    Further trailing semicolons and comments before it are removed too.
    """

    body = query
    changed = False
    while True:
        match = _COMMENTS_AFTER_STATEMENT_END.search(body)
        if match is None:
            break
        body = _strip_statement_end(body[: match.start()])
        changed = True
    return body if changed and body else None


def _first_word(query: str) -> str:
    """The first word of a query, after blanks, comments and opening parentheses."""

    position = 0
    while True:
        skipped = _SQL_SKIP.match(query, position)
        if skipped is None or skipped.end() == position:
            break
        position = skipped.end()
    word = _SQL_WORD.match(query, position)
    return word.group(0) if word else ""


def _starts_like_a_statement(query: str) -> bool:
    return _first_word(query).lower() in _STATEMENT_KEYWORDS


class NotAQuery(Exception):
    """The text starts like a statement; nothing ran."""

    def __init__(self, starts_with: str) -> None:
        super().__init__(f"the SQL starts with {starts_with}, which is not a query")
        self.starts_with = starts_with


def single_query(spark: SparkSession, text: str) -> DataFrame:
    """The lazy result of ``text``, which must be exactly one query.

    Raises NotAQuery for text that starts like a common statement, and Spark's own
    error for anything else that is not one valid query.
    """

    body = _strip_statement_end(text)
    if _starts_like_a_statement(body):
        raise NotAQuery(_first_word(body).upper())
    # Bandit B608 is suppressed: the text is the feed author's own query (configuration is
    # trusted code, SECURITY.md), wrapped as a subquery so it can only be one query; the
    # alias is a constant.
    try:
        statement = f"SELECT * FROM (\n{body}\n) AS {_ALIAS}"  # nosec B608
        return spark.sql(statement)  # pyright: ignore[reportUnknownMemberType]
    except Exception:
        # 'SELECT ...; -- note' ends with a comment after its semicolon. Text after the
        # last ';' could also be inside a string literal, so the text without it is only
        # tried when the text as written fails.
        shorter = _strip_comments_after_statement_end(body)
        if shorter is None:
            raise
        statement = f"SELECT * FROM (\n{shorter}\n) AS {_ALIAS}"  # nosec B608
        return spark.sql(statement)  # pyright: ignore[reportUnknownMemberType]
