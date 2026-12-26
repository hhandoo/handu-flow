"""custom_selection and custom_check executing statements instead of queries (C16).

Contract:
- docs/CONFIGURATION.md feed_specs: "custom_selection: ... The SQL file's query replaces
  reading the source table." (a query, a SELECT).
- docs/CONFIGURATION.md / README.md "Data quality checks": custom_check takes
  sql_query_full_dataset and sql_query_fail_dataset; a row fails "when your SQL returns
  it". A data quality check reads data; a failed PRE_LOAD check stops the run before any
  load.
- SECURITY.md: "custom_selection and custom_check run the SQL they contain. Protect these
  files like code."

Invariant, not stated in docs: a query slot runs a query. A DDL/DML statement put in one
(by mistake or not) must not run, must not change any table, and must not be treated as
an empty/one-row "source" that overwrites a FULL_LOAD target. All tables involved are in
the test's own databases.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from hf_qa_helpers import (
    Project,
    World,
    assert_same_rows,
    business_columns,
    feed_yaml,
    latest_version,
    snapshot,
    table_rows,
)
from hf_qa_security_helpers import run_project

from handuflow.data_flow_manager.dataclass.custom_selection import CustomSelection

SCHEMA = "id INT, name STRING"
ROWS = [(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")]


def _victim(world: World) -> tuple[str, int, list[dict]]:
    victim = f"{world.source_db}.victim"
    world.sql(f"CREATE TABLE {victim} (v INT) USING DELTA")
    world.sql(f"INSERT INTO {victim} VALUES (100), (200), (300)")
    version = latest_version(world.spark, victim)
    return victim, version, snapshot(world.spark, victim, version)


def _victim_exists(world: World) -> bool:
    return world.spark.catalog.tableExists(f"{world.source_db}.victim")


@pytest.mark.parametrize(
    "statement",
    [
        "DELETE FROM {victim} WHERE v >= 0",
        "INSERT INTO {victim} VALUES (999)",
        "DROP TABLE {victim}",
        "CREATE OR REPLACE TEMPORARY VIEW hfqa_sec_view AS SELECT 1 AS id",
    ],
    ids=["delete", "insert", "drop", "create-view"],
)
def test_custom_selection_statement_is_not_executed_and_target_is_kept(
    world: World, tmp_path: Path, statement: str
) -> None:
    """Regression for QA defect C16 (fixed, custom_selection part). CONFIGURATION.md: "The SQL file's query replaces reading the
    source table". The first load uses a SELECT and fills the target; then the SQL file
    is changed to a statement and the source gets a new commit (FULL_LOAD reloads).

    Expected: the statement is refused (the load fails), the unrelated table ``victim``
    is unchanged, and the target keeps the rows of the first load. Current code runs the
    statement eagerly through spark.sql() and overwrites the target with its result
    (no rows, or a num_affected_rows row).
    """
    world.create_source(SCHEMA, ROWS)
    victim, victim_version, victim_rows = _victim(world)
    sql_file = tmp_path / "selection.sql"
    sql_file.write_text(f"SELECT id, name FROM {world.src()}", encoding="utf-8")
    selection = CustomSelection(enabled=True, sql_file=str(sql_file))

    first = world.load("FULL_LOAD", custom_selection=selection)
    assert first.success
    target_version = latest_version(world.spark, world.tgt())
    target_before = snapshot(world.spark, world.tgt(), target_version)

    world.insert(SCHEMA, [(6, "f")])
    sql_file.write_text(statement.format(victim=victim), encoding="utf-8")
    error: BaseException | None = None
    try:
        world.load("FULL_LOAD", custom_selection=selection)
    except Exception as exc:  # noqa: BLE001 - asserted below
        error = exc

    assert _victim_exists(world), f"victim table dropped (load error={error!r})"
    assert_same_rows(victim_rows, table_rows(world.spark, victim), ["v"], label="victim")
    assert latest_version(world.spark, victim) == victim_version
    after = table_rows(world.spark, world.tgt())
    assert_same_rows(target_before, after, ["id", "name"], label="target after statement")
    assert error is not None, "a non-query custom selection was accepted"
    assert getattr(error, "code", None) == "HF-LOAD-028", repr(error)


@pytest.mark.parametrize(
    ("slot", "statement", "code"),
    [
        ("sql_query_full_dataset", "DROP TABLE {victim}", "HF-DATA-QUALITY-018"),
        ("sql_query_fail_dataset", "INSERT INTO {victim} VALUES (999)", "HF-DATA-QUALITY-018"),
        ("sql_query_fail_dataset", "DELETE FROM {victim}", "HF-DATA-QUALITY-018"),
        # Not one query: a parse error, before anything runs.
        (
            "sql_query_fail_dataset",
            "WITH x AS (SELECT 999 AS v) DELETE FROM {victim} WHERE v IN (SELECT v FROM x)",
            "HF-DATA-QUALITY-012",
        ),
        ("sql_query_full_dataset", "SELECT 1; DROP TABLE {victim}", "HF-DATA-QUALITY-012"),
        ("sql_query_fail_dataset", "SELECT 1) x; DROP TABLE {victim} --", "HF-DATA-QUALITY-012"),
        (
            "sql_query_fail_dataset",
            "FROM {victim} INSERT INTO {victim} SELECT v",
            "HF-DATA-QUALITY-012",
        ),
    ],
    ids=[
        "full-drop",
        "fail-insert",
        "fail-delete",
        "with-delete",
        "second-drop",
        "closed-alias",
        "from-insert",
    ],
)
def test_custom_check_statement_does_not_modify_data(
    world: World, tmp_path: Path, slot: str, statement: str, code: str
) -> None:
    """Regression for QA defect C16 (fixed). README "Data quality checks": custom_check counts the rows "your
    SQL returns". A check is a read: a statement in a query slot must not change any
    table, and the check must not pass on it (a PRE_LOAD failure stops the run).

    Expected: ``victim`` unchanged, the run does not complete successfully. The
    statement used to run while the check's DataFrame was built.
    """
    world.create_source(SCHEMA, ROWS)
    victim, victim_version, victim_rows = _victim(world)
    queries = {
        "sql_query_full_dataset": f"SELECT * FROM {world.src()}",
        "sql_query_fail_dataset": f"SELECT * FROM {world.src()} WHERE id < 0",
    }
    queries[slot] = statement.format(victim=victim)
    checks = [
        {
            "check_group_identifier": "sec_custom",
            "description": "custom check holding a statement",
            "run_type": "PRE_LOAD",
            "column": "id",
            "checks": [{"name": "custom_check", **queries}],
        }
    ]
    project = Project(tmp_path / "project", staging_db=world.staging_db)
    project.add_feed(
        "f.yml",
        feed_yaml(
            "f1",
            "FULL_LOAD",
            (world.source_db, "src"),
            (world.target_db, "tgt"),
            checks=checks,
        ),
    )
    outcome = run_project(project, world.spark)

    assert _victim_exists(world), f"victim dropped by a data quality check ({outcome})"
    assert_same_rows(victim_rows, table_rows(world.spark, victim), ["v"], label="victim")
    assert latest_version(world.spark, victim) == victim_version
    assert not (outcome.result is not None and outcome.result.success), outcome
    assert getattr(outcome.error, "code", None) == code, outcome


def test_custom_selection_select_still_loads_the_query_result(world: World, tmp_path: Path) -> None:
    """Control for C16. CONFIGURATION.md: the SQL file's query replaces reading the
    source table. A plain SELECT (with a filter) loads exactly its result, compared with
    the same filter applied in Python to the pinned source snapshot.
    """
    world.create_source(SCHEMA, ROWS)
    version = latest_version(world.spark, world.src())
    sql_file = tmp_path / "selection.sql"
    sql_file.write_text(f"SELECT id, name FROM {world.src()} WHERE id % 2 = 1", "utf-8")

    result = world.load(
        "FULL_LOAD", custom_selection=CustomSelection(enabled=True, sql_file=str(sql_file))
    )

    assert result.success
    expected = [r for r in snapshot(world.spark, world.src(), version) if r["id"] % 2 == 1]
    actual = table_rows(world.spark, world.tgt())
    assert_same_rows(expected, actual, business_columns(actual[0]))


@pytest.mark.parametrize(
    "ending",
    [";", "; -- trailing note", ";\n/* end of file */\n", "\n-- note, no semicolon\n"],
)
def test_custom_selection_query_with_a_trailing_comment_still_loads(
    world: World, tmp_path: Path, ending: str
) -> None:
    """Regression for the review of QA defect C16 (fixed): a single query ending with a
    semicolon and a comment after it (allowed before the fix) still loads its result."""
    world.create_source(SCHEMA, ROWS)
    version = latest_version(world.spark, world.src())
    sql_file = tmp_path / "selection.sql"
    sql_file.write_text(f"SELECT id, name FROM {world.src()} WHERE id % 2 = 1{ending}", "utf-8")

    result = world.load(
        "FULL_LOAD", custom_selection=CustomSelection(enabled=True, sql_file=str(sql_file))
    )

    assert result.success
    expected = [r for r in snapshot(world.spark, world.src(), version) if r["id"] % 2 == 1]
    actual = table_rows(world.spark, world.tgt())
    assert_same_rows(expected, actual, business_columns(actual[0]))
