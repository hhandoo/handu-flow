"""optimize_command where / zorder_by values spliced into OPTIMIZE SQL (C47).

Contract:
- docs/CONFIGURATION.md feed_specs: "optimize_command: Optional: enabled (bool), where
  (map of column -> value), zorder_by (list). Runs OPTIMIZE after the load."
- docs/load-types.md step 8 "Maintain. Apply partition_columns, run optimize_command when
  enabled, and run vacuum".

A where entry ``{country: V}`` means "the partition whose country equals the value V";
a zorder entry names one column. Oracle: Delta DESCRIBE HISTORY of the target (which
partitions an OPTIMIZE commit touched and how many files it removed) and the source
snapshot at the pinned version. Every row is written to its own file
(``spark.sql.files.maxRecordsPerFile = 1``) so that an OPTIMIZE that covers a partition
always has files to compact.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Any

import pytest
from hf_qa_helpers import World, assert_same_rows, latest_version, snapshot, table_rows
from pyspark.sql import SparkSession

from handuflow.data_flow_manager.dataclass.optimize_command import OptimizeCommand

SCHEMA = "id INT, country STRING, v INT"


@pytest.fixture
def one_row_per_file(small_spark: SparkSession) -> Iterator[None]:
    key = "spark.sql.files.maxRecordsPerFile"
    previous = small_spark.conf.get(key, None)
    small_spark.conf.set(key, "1")
    yield
    if previous is None:
        small_spark.conf.unset(key)
    else:
        small_spark.conf.set(key, previous)


def _optimize_commits(world: World) -> list[dict[str, Any]]:
    rows = (
        world.spark.sql(f"DESCRIBE HISTORY {world.tgt()}")
        .where("operation = 'OPTIMIZE'")
        .select("version", "operationParameters", "operationMetrics")
        .collect()
    )
    return [
        {
            "version": int(r["version"]),
            "parameters": dict(r["operationParameters"] or {}),
            "metrics": dict(r["operationMetrics"] or {}),
        }
        for r in rows
    ]


def _load(world: World, optimize: OptimizeCommand) -> tuple[Any, BaseException | None]:
    try:
        return (
            world.load("FULL_LOAD", partition_columns=["country"], optimize_command=optimize),
            None,
        )
    except Exception as error:  # noqa: BLE001 - asserted by the caller
        return None, error


def test_where_value_with_a_quote_optimizes_that_partition(
    world: World, one_row_per_file: None
) -> None:
    """Regression for QA defect C47 (fixed). CONFIGURATION.md: where is a "map of column -> value"; the feed
    loads and OPTIMIZE runs after the load. A country value "Cote d'Ivoire" is an
    ordinary partition value.

    Expected: the load succeeds, the target equals the source snapshot, and an OPTIMIZE
    commit compacted the files of that partition. Current code renders
    ``WHERE `country` = 'Cote d'Ivoire'`` (unbalanced quote): OPTIMIZE_FAILED after
    the target was already overwritten.
    """
    rows = [(i, "Cote d'Ivoire", i) for i in range(1, 5)] + [(9, "fr", 9)]
    world.create_source(SCHEMA, rows)
    version = latest_version(world.spark, world.src())

    result, error = _load(
        world, OptimizeCommand(enabled=True, where=[{"country": "Cote d'Ivoire"}])
    )

    assert error is None, f"load raised {error!r}"
    assert result.success
    assert_same_rows(
        snapshot(world.spark, world.src(), version),
        table_rows(world.spark, world.tgt()),
        ["id", "country", "v"],
    )
    commits = _optimize_commits(world)
    assert commits and int(commits[-1]["metrics"].get("numRemovedFiles", "0")) >= 4, commits


def test_control_plain_where_value_optimizes_only_that_partition(
    world: World, one_row_per_file: None
) -> None:
    """Control for C47 (passes on correct code). CONFIGURATION.md: where is a map of
    column -> value. ``{country: fr}`` compacts the 4 one-row files of partition 'fr'
    (and nothing of partition 'de', 3 files); the target equals the pinned source
    snapshot.
    """
    rows = [(i, "fr", i) for i in range(1, 5)] + [(i, "de", i) for i in range(5, 8)]
    world.create_source(SCHEMA, rows)
    version = latest_version(world.spark, world.src())

    result, error = _load(world, OptimizeCommand(enabled=True, where=[{"country": "fr"}]))

    assert error is None, repr(error)
    assert result.success
    assert_same_rows(
        snapshot(world.spark, world.src(), version),
        table_rows(world.spark, world.tgt()),
        ["id", "country", "v"],
    )
    commits = _optimize_commits(world)
    assert len(commits) == 1, commits
    assert int(commits[0]["metrics"]["numRemovedFiles"]) == 4, commits
    # numAddedFiles is not checked: maxRecordsPerFile = 1 also splits OPTIMIZE's output


@pytest.mark.parametrize(
    ("label", "where"),
    [
        ("value closes the quote", {"country": "zz' OR '1'='1"}),
        ("column closes the backtick", {"country` = 'zz' OR `country": "a"}),
    ],
)
def test_where_entry_cannot_widen_the_optimize_predicate(
    world: World, one_row_per_file: None, label: str, where: dict[str, str]
) -> None:
    """Regression for QA defect C47 (fixed). CONFIGURATION.md: where is a map of column -> value. Neither
    entry names an existing (column, value) partition: the value ``zz' OR '1'='1`` is
    not a country in the data, and ``country` = 'zz' OR `country`` is not a column.

    Expected: no partition is compacted (or the configuration is rejected). Current
    code splices the text into ``OPTIMIZE ... WHERE`` and the predicate is widened: the
    files of partitions 'a' and 'b' are rewritten.
    """
    rows = [(1, "a", 1), (2, "a", 2), (3, "a", 3), (4, "b", 4), (5, "b", 5), (6, "b", 6)]
    world.create_source(SCHEMA, rows)

    _load(world, OptimizeCommand(enabled=True, where=[where]))

    widened = [
        c for c in _optimize_commits(world) if int(c["metrics"].get("numRemovedFiles", "0")) > 0
    ]
    assert widened == [], f"{label}: OPTIMIZE compacted partitions it was not given: {widened}"


def test_where_value_with_a_backslash_is_compared_literally(
    world: World, one_row_per_file: None
) -> None:
    """Regression for QA defect C47 (fixed). CONFIGURATION.md: where is a map of column -> value. The value
    ``C:\\temp`` (backslash + 't') must select the partition holding exactly that value.

    Current code puts it in a SQL string literal unescaped, where ``\\t`` is a TAB: the
    predicate matches nothing and the partition is silently left uncompacted.
    """
    value = "C:\\temp"
    rows = [(i, value, i) for i in range(1, 5)] + [(9, "x", 9)]
    world.create_source(SCHEMA, rows)

    result, error = _load(world, OptimizeCommand(enabled=True, where=[{"country": value}]))

    assert error is None, f"load raised {error!r}"
    assert result.success
    commits = _optimize_commits(world)
    removed = sum(int(c["metrics"].get("numRemovedFiles", "0")) for c in commits)
    assert removed >= 4, f"partition {value!r} not compacted; OPTIMIZE commits: {commits}"


def test_zorder_column_cannot_comment_out_the_rest_of_the_statement(
    world: World, one_row_per_file: None
) -> None:
    """Regression for QA defect C47 (fixed). CONFIGURATION.md: zorder_by is a list of columns. ``v`) --`` is
    not a column of the table.

    Expected: the configuration is rejected or OPTIMIZE fails (OPTIMIZE_FAILED,
    ERROR_CODES.md HF-LOAD-007); the table is never Z-ordered by some other column.
    Current code renders ``ZORDER BY (`v`) --`)``: the comment hides the rest and the
    table is silently Z-ordered by ``v``.
    """
    world.create_source(SCHEMA, [(1, "a", 1), (2, "a", 2), (3, "a", 3)])

    result, error = _load(world, OptimizeCommand(enabled=True, zorder_by=["v`) --"]))

    zordered = [
        c
        for c in _optimize_commits(world)
        if json.loads(c["parameters"].get("zOrderBy", "[]") or "[]")
    ]
    assert zordered == [], f"Z-ordered by a column that was not configured: {zordered}"
    assert error is not None and getattr(error, "code", None) == "HF-LOAD-007", (
        f"expected OPTIMIZE_FAILED, got result={result} error={error!r}"
    )
