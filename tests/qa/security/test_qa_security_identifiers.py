"""SQL identifiers built from configuration: backticks, comments, spaces, semicolons.

Contract:
- docs/CONFIGURATION.md "source and target": "Identifiers are normalised (backticks
  removed, compared case-insensitively)."
- docs/CONFIGURATION.md "load_details": "no two feeds may write the same target table"
  (validation).
- SECURITY.md: feed YAML and config.ini are trusted input. The tests below show what a
  single character in a name does to the SQL text handu-flow builds (C10, C63).

Oracle: Delta time travel of the tables involved and plain Python; no handu-flow
internals build expected rows.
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
from hf_qa_security_helpers import context_with_staging, run_project

from handuflow.data_flow_manager.load_strategy import STRATEGIES
from handuflow.dataclasses.address import Address
from handuflow.dataclasses.staging_layer import StagingLayerConfiguration
from handuflow.platform.exceptions.base import HanduflowError

SCHEMA = "id INT, name STRING"
ROWS_A = [(1, "a1"), (2, "a2"), (3, "a3")]
ROWS_B = [(10, "b10"), (20, "b20")]


def _tables_in(world: World, database: str) -> set[str]:
    return {
        row["tableName"]
        for row in world.spark.sql(f"SHOW TABLES IN {database}").collect()
        if not row["isTemporary"]
    }


def _database_exists(world: World, database: str) -> bool:
    return world.spark.catalog.databaseExists(database)


# ----------------------------------------------------------------------------- unit level


def test_table_identifier_escapes_a_backtick_inside_a_name() -> None:
    """Regression for QA defect C10 (fixed). A name part is quoted as one identifier: a
    backtick inside it must be doubled (Spark SQL quoting rule), so that the part cannot end the quoted
    identifier early. Invariant, not stated in docs (the docs only say identifiers are
    normalised); handu-flow even ships quote() doing exactly this, unused here.
    """
    address = Address(None, ("db",), "a`b", "delta")
    assert address.table_identifier == "`db`.`a``b`"
    assert address.namespace_identifier == "`db`"


def test_staging_identifier_escapes_a_backtick_in_prefix_and_suffix() -> None:
    """Regression for QA defect C10 (fixed). The staging table name is one identifier
    (CONFIGURATION.md [STAGING_LAYER]: ``<table_prefix><target namespace>_<hash>__<target
    name><table_suffix>``), so backticks in table_prefix / table_suffix must be escaped.
    Invariant, not stated in docs.
    """
    staging = StagingLayerConfiguration(
        catalog=None,
        namespace=("stg",),
        table_prefix="p`",
        table_suffix="`s",
        format="delta",
    )
    assert staging.get_table_identifier("ns", "t") == "`stg`.`p``ns__t``s`"


# ------------------------------------------------------------------------ statement change


def test_staging_prefix_with_backtick_and_comment_does_not_drop_an_unrelated_table(
    world: World,
) -> None:
    """Regression for QA defect C10 (fixed). Invariant, not stated in docs: a load only
    ever drops its own staging table (load-types.md step 5: "The staging table (one per target ...) is
    dropped and rewritten").

    config.ini [STAGING_LAYER] table_prefix = "victim` --" (never validated). The staging
    statement becomes ``DROP TABLE IF EXISTS `stg`.`victim` --...`` and Spark's
    DataFrameWriter also accepts the trailing comment, so the unrelated table
    ``stg.victim`` is dropped and replaced by staging rows.
    """
    world.create_source(SCHEMA, ROWS_A)
    world.sql(f"CREATE DATABASE IF NOT EXISTS {world.staging_db}")
    victim = f"{world.staging_db}.victim"
    world.sql(f"CREATE TABLE {victim} (v STRING) USING DELTA")
    world.sql(f"INSERT INTO {victim} VALUES ('keep-1'), ('keep-2')")
    victim_version = latest_version(world.spark, victim)
    expected_victim = snapshot(world.spark, victim, victim_version)

    manifest = world.manifest("FULL_LOAD")
    context = context_with_staging(world, table_prefix="victim` --")
    error: BaseException | None = None
    try:
        STRATEGIES["FULL_LOAD"](manifest, context).execute()
    except Exception as exc:  # noqa: BLE001 - either outcome is checked below
        error = exc

    assert "victim" in _tables_in(world, world.staging_db), f"victim dropped (load error={error})"
    assert_same_rows(expected_victim, table_rows(world.spark, victim), ["v"], label="victim")
    assert latest_version(world.spark, victim) == victim_version


def test_target_name_with_comment_cannot_bypass_the_one_writer_per_target_rule(
    world: World, tmp_path: Path
) -> None:
    """Regression for QA defect NEW-security-3 (fixed); validation now rejects a name with
    a backtick inside it (HF-VALIDATION-107); the identifier-escaping part of C10 is
    fixed too. CONFIGURATION.md load_details: "no two feeds may write the same
    target table". Feed f1 writes ``tgt``; feed f2 (depends_on f1, so it runs second)
    names its target ``tgt` --x``. Validation compares the names as different, and the
    SQL / DataFrameWriter treat ``\\`db\\`.\\`tgt\\` --x\\``` as ``db.tgt``: f2 overwrites
    f1's target.

    Expected: the run is rejected, or at least ``tgt`` still holds exactly f1's source
    snapshot (f2's rows never land in it).
    """
    world.create_source(SCHEMA, ROWS_A, name="src_a")
    world.create_source(SCHEMA, ROWS_B, name="src_b")
    version_a = latest_version(world.spark, world.src("src_a"))
    project = Project(tmp_path / "project", staging_db=world.staging_db)
    project.add_feed(
        "f1.yml",
        feed_yaml("f1", "FULL_LOAD", (world.source_db, "src_a"), (world.target_db, "tgt")),
    )
    project.add_feed(
        "f2.yml",
        feed_yaml(
            "f2",
            "FULL_LOAD",
            (world.source_db, "src_b"),
            (world.target_db, "tgt` --x"),
            depends_on=["f1"],
            checks=[
                {
                    "check_group_identifier": "f2_pre",
                    "description": "ids present",
                    "run_type": "PRE_LOAD",
                    "column": "id",
                    "checks": [{"name": "null_check"}],
                }
            ],
        ),
    )
    outcome = run_project(project, world.spark)

    if _database_exists(world, world.target_db) and "tgt" in _tables_in(world, world.target_db):
        actual = table_rows(world.spark, world.tgt())
        assert_same_rows(
            snapshot(world.spark, world.src("src_a"), version_a),
            actual,
            business_columns(actual[0]) if actual else ["id", "name"],
            label=f"tgt after run (result={outcome.result}, error={outcome.error!r})",
        )


def test_backticked_names_are_normalised_as_documented(world: World, tmp_path: Path) -> None:
    """Regression for QA defect C10 (fixed). CONFIGURATION.md "source and target":
    "Identifiers are normalised (backticks removed, compared case-insensitively)." A feed whose target name is written
    ``"`tgt`"`` must therefore load into ``tgt``, exactly like ``tgt``.
    """
    world.create_source(SCHEMA, ROWS_A)
    version = latest_version(world.spark, world.src())
    project = Project(tmp_path / "project", staging_db=world.staging_db)
    project.add_feed(
        "f.yml",
        feed_yaml("f1", "FULL_LOAD", (world.source_db, "src"), (world.target_db, "`tgt`")),
    )
    outcome = run_project(project, world.spark)

    assert outcome.error is None, f"load raised {outcome.error!r}"
    assert outcome.result is not None and outcome.result.success, outcome.result
    actual = table_rows(world.spark, world.tgt())
    assert_same_rows(snapshot(world.spark, world.src(), version), actual, ["id", "name"])


@pytest.mark.parametrize(
    ("namespace_kind", "bad_name"),
    [
        ("table", "my tgt"),
        ("table", "t;DROP"),
        ("table", "t--x"),
        ("namespace", "qa ns;--"),
    ],
)
def test_names_with_space_semicolon_or_dashes_fail_cleanly_without_side_effects(
    world: World, tmp_path: Path, namespace_kind: str, bad_name: str
) -> None:
    """QA-REFUTES C10 (for names without a backtick). Invariant, not stated in docs: a
    name with a space, a semicolon or ``--`` is quoted as one identifier, so it can only
    be rejected (the metastore allows ``[A-Za-z0-9_]``) and never changes the statement.

    Expected: the run does not succeed, the failure is a HanduflowError (stable HF code,
    README "Errors"), and no table other than the configured ones appears.
    """
    world.create_source(SCHEMA, ROWS_A)
    source_version = latest_version(world.spark, world.src())
    world.sql(f"CREATE DATABASE IF NOT EXISTS {world.target_db}")
    target = (world.target_db, bad_name) if namespace_kind == "table" else (bad_name, "tgt")
    project = Project(tmp_path / "project", staging_db=world.staging_db)
    project.add_feed("f.yml", feed_yaml("f1", "FULL_LOAD", (world.source_db, "src"), target))
    outcome = run_project(project, world.spark)

    assert not (outcome.result is not None and outcome.result.success), outcome.result
    if outcome.error is not None:
        assert isinstance(outcome.error, HanduflowError), repr(outcome.error)
    assert _tables_in(world, world.target_db) == set()
    assert _tables_in(world, world.source_db) == {"src"}
    assert latest_version(world.spark, world.src()) == source_version
