"""null_check, not_blank_check and duplicate_check against a plain-Python oracle.

Each test writes a real feed YAML, checks that it passes handu-flow's validation, runs
``DataQualityManager(context).run("PRE_LOAD")`` on the feed's Delta source and compares
every CheckResult field with counts computed in Python from the rows read back from the
source (``snapshot``).

Contract (README.md, "Data quality checks"):

| Check | Fails a row when |
| null_check | the column is NULL |
| not_blank_check | the column is empty or only whitespace (NULLs are left to null_check) |
| duplicate_check | the column's value occurs more than once |

"threshold is the fraction of failing rows tolerated ...; without one, any failing row
fails the check."
"""

from __future__ import annotations

from hf_qa_dq_support import (
    DQProject,
    assert_result,
    by_group,
    check,
    failing_blank,
    failing_duplicate,
    failing_null,
    group,
)
from hf_qa_helpers import World, feed_yaml, snapshot


def _feed(world: World, groups: list[dict]) -> dict:
    return feed_yaml(
        "dq_cols", "FULL_LOAD", (world.source_db, "src"), (world.target_db, "tgt"), checks=groups
    )


def _column(rows: list[dict], name: str) -> list:
    return [row[name] for row in rows]


def test_null_check_counts_sql_nulls_only(world: World, project: DQProject) -> None:
    """README: null_check fails a row when "the column is NULL".

    NaN, +-0.0, infinities and the text 'null' / '' are values, not NULL (Spark SQL
    "NaN Semantics": NaN is a value). Expected counts come from the source snapshot.
    QA-REFUTES C22 (null_check part): NaN is not NULL, as documented.
    """
    schema = "id INT, d DOUBLE, s STRING"
    rows = [
        (1, float("nan"), None),
        (2, None, ""),
        (3, 0.0, "null"),
        (4, -0.0, "NULL"),
        (5, float("inf"), " "),
        (6, None, None),
        (7, float("-inf"), "x"),
    ]
    world.create_source(schema, rows)
    project.add_feed(
        "f.yml",
        _feed(
            world,
            [
                group("nulls_d", "d", [check("null_check")]),
                group("nulls_s", "s", [check("null_check", threshold=0.3)]),
            ],
        ),
    )

    results = by_group(project.run_checks(world.spark))

    source = snapshot(world.spark, world.src())
    assert_result(
        results["nulls_d"],
        total=len(source),
        failed=failing_null(_column(source, "d")),
        check_name="null_check",
        column="d",
        run_type="PRE_LOAD",
        table_contains=world.source_db,
    )
    assert_result(
        results["nulls_s"],
        total=len(source),
        failed=failing_null(_column(source, "s")),
        threshold=0.3,
        check_name="null_check",
        column="s",
    )
    assert failing_null(_column(source, "d")) == 2  # oracle sanity: NaN rows are not NULL


def test_not_blank_check_fails_ascii_whitespace_only_values(
    world: World, project: DQProject
) -> None:
    """Regression for QA defect C19 (fixed). README: not_blank_check fails a row when "the column is empty or only
    whitespace (NULLs are left to null_check)".

    Tab, newline, CR/LF, vertical tab and form feed are whitespace in every definition
    (C isspace, Java Character.isWhitespace, Unicode White_Space). Rows that are only
    such characters must fail; NULL and values with any other character must not. With
    no threshold the check must fail (it currently passes: the rows load as "not blank").
    """
    schema = "id INT, s STRING"
    values = ["\t", "\n", "\r\n", " \t ", "\x0b", "\x0c", None, "a", " b\t", "\tc"]
    world.create_source(schema, list(enumerate(values)))
    project.add_feed("f.yml", _feed(world, [group("blank_ascii", "s", [check("not_blank_check")])]))

    results = by_group(project.run_checks(world.spark))

    source = snapshot(world.spark, world.src())
    expected_failed = failing_blank(_column(source, "s"))
    assert expected_failed == 6  # oracle sanity
    assert_result(
        results["blank_ascii"],
        total=len(source),
        failed=expected_failed,
        check_name="not_blank_check",
        column="s",
    )


def test_not_blank_check_fails_unicode_whitespace_only_values(
    world: World, project: DQProject
) -> None:
    """Regression for QA defect C19 (fixed). README: not_blank_check fails a row that is "only whitespace".

    NO-BREAK SPACE (U+00A0), EM SPACE (U+2003), LINE SEPARATOR (U+2028) and IDEOGRAPHIC
    SPACE (U+3000) are Unicode White_Space characters (Python str.isspace() is True),
    common in spreadsheet and CJK-sourced text. A value made only of them is blank.
    """
    schema = "id INT, s STRING"
    values = ["\u00a0", "\u3000", "\u2003", "\u2028", " \u00a0 \t", "x\u00a0", "\u00a0y", None]
    world.create_source(schema, list(enumerate(values)))
    project.add_feed(
        "f.yml", _feed(world, [group("blank_unicode", "s", [check("not_blank_check")])])
    )

    results = by_group(project.run_checks(world.spark))

    source = snapshot(world.spark, world.src())
    expected_failed = failing_blank(_column(source, "s"))
    assert expected_failed == 5  # oracle sanity
    assert_result(results["blank_unicode"], total=len(source), failed=expected_failed)


def test_duplicate_check_counts_every_copy_and_ignores_nulls(
    world: World, project: DQProject
) -> None:
    """README: duplicate_check fails a row when "the column's value occurs more than once":
    every row holding a repeated value fails (all copies, not only the extra ones).

    NULL is no value (SQL), so several NULLs are not duplicates of each other; strings
    compare exactly ('a' vs 'a ' vs 'A' differ). "NULL is no value": invariant, not
    stated in docs. QA-REFUTES C22 (duplicate_check NULL part does not contradict README;
    the NULL rule itself is undocumented).
    """
    schema = "id INT, n INT, s STRING"
    rows = [
        (1, 1, "a"),
        (2, 1, "a "),
        (3, 2, "A"),
        (4, None, "a"),
        (5, None, ""),
        (6, None, ""),
        (7, 3, None),
        (8, 3, None),
        (9, 3, "b"),
        (10, 4, "c"),
    ]
    world.create_source(schema, rows)
    project.add_feed(
        "f.yml",
        _feed(
            world,
            [
                group("dup_n", "n", [check("duplicate_check")]),
                group("dup_s", "s", [check("duplicate_check", threshold=0.4)]),
                group("dup_id", "id", [check("duplicate_check")]),
            ],
        ),
    )

    results = by_group(project.run_checks(world.spark))

    source = snapshot(world.spark, world.src())
    assert failing_duplicate(_column(source, "n")) == 5  # oracle sanity: 1,1,3,3,3
    assert failing_duplicate(_column(source, "s")) == 4  # 'a','a','',''
    assert_result(results["dup_n"], total=10, failed=failing_duplicate(_column(source, "n")))
    assert_result(
        results["dup_s"],
        total=10,
        failed=failing_duplicate(_column(source, "s")),
        threshold=0.4,
    )
    assert_result(results["dup_id"], total=10, failed=0)


def test_duplicate_check_uses_sql_equality_for_nan_and_signed_zero(
    world: World, project: DQProject
) -> None:
    """README: duplicate_check fails rows whose value "occurs more than once".

    Equality is Spark SQL equality: NaN = NaN and -0.0 = 0.0 (Spark SQL reference,
    "NaN Semantics"), so two NaN rows, and a 0.0 next to a -0.0, are duplicates. NULLs
    are not. Invariant, not stated in docs. QA-REFUTES C22 (NaN part).
    """
    schema = "id INT, d DOUBLE"
    rows = [
        (1, float("nan")),
        (2, float("nan")),
        (3, 0.0),
        (4, -0.0),
        (5, 1.5),
        (6, None),
        (7, None),
        (8, float("inf")),
    ]
    world.create_source(schema, rows)
    project.add_feed("f.yml", _feed(world, [group("dup_d", "d", [check("duplicate_check")])]))

    results = by_group(project.run_checks(world.spark))

    source = snapshot(world.spark, world.src())
    expected_failed = failing_duplicate(_column(source, "d"))
    assert expected_failed == 4  # oracle sanity
    assert_result(results["dup_d"], total=8, failed=expected_failed)


def test_not_blank_check_fails_empty_and_space_only_values_not_nulls(
    world: World, project: DQProject
) -> None:
    """README: not_blank_check fails a row when "the column is empty or only whitespace
    (NULLs are left to null_check)". '' and space-only values fail, NULL and values with
    text do not; 3 failing of 6 with threshold 0.5 is exactly the tolerated share.
    """
    schema = "id INT, s STRING"
    values = ["", " ", "     ", None, "a", " a "]
    world.create_source(schema, list(enumerate(values)))
    project.add_feed(
        "f.yml",
        _feed(
            world,
            [
                group("blank_sp", "s", [check("not_blank_check", threshold=0.5)]),
                group("blank_sp_strict", "id", [check("not_blank_check")]),
            ],
        ),
    )

    results = by_group(project.run_checks(world.spark))

    source = snapshot(world.spark, world.src())
    expected_failed = failing_blank(_column(source, "s"))
    assert expected_failed == 3  # oracle sanity
    assert_result(results["blank_sp"], total=6, failed=expected_failed, threshold=0.5)
    # An INT column has no blank text: cast to string, no value is empty.
    assert_result(results["blank_sp_strict"], total=6, failed=0)
