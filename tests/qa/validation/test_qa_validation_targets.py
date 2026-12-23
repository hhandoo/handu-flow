"""One table, one writer: target uniqueness across spellings (C02) and source == target (C04).

Contract:
- load-types.md, Preconditions: "Each target table is written by only one feed | all |
  validation | validation error"; ERROR_CODES.md HF-VALIDATION-105 "Each target table
  must be written by only one feed; several feeds name it."
- CONFIGURATION.md, source and target: "catalog (optional), namespace (list of parts)
  and name identify the table [...] Identifiers are normalised (backticks removed,
  compared case-insensitively)"; feed YAML: "catalog: # optional; empty = session
  default catalog".
- CONFIGURATION.md, introduction: a violation "stops the run with stage VALIDATION".
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from hf_qa_helpers import World, feed_yaml
from hf_qa_validation_support import (
    ValProject,
    assert_catalog_unchanged,
    capture_catalog,
    check_rejected_at_validation,
    run_project,
)
from pyspark.sql import SparkSession

SCHEMA = "id INT, name STRING"


def _two_sources(world: World) -> None:
    world.create_source(SCHEMA, [(1, "from_s1"), (2, "from_s1")], name="s1")
    world.create_source(SCHEMA, [(7, "from_s2")], name="s2")
    world.insert(SCHEMA, [(8, "from_s2")], name="s2")  # s2 is at a higher version than s1


def _target(catalog: Any, namespace: Any, name: str) -> dict[str, Any]:
    return {"catalog": catalog, "namespace": namespace, "name": name, "format": "delta"}


def _spellings(world: World) -> dict[str, tuple[dict[str, Any], dict[str, Any]]]:
    db = world.target_db
    return {
        # defects (C02)
        "catalog_omitted_vs_spark_catalog": (
            _target(None, [db], "orders"),
            _target("spark_catalog", [db], "orders"),
        ),
        "catalog_in_namespace_list": (
            _target(None, [db], "orders"),
            _target(None, ["spark_catalog", db], "orders"),
        ),
        "blank_catalog_vs_spark_catalog": (
            _target("  ", [db], "orders"),
            _target("spark_catalog", [db], "orders"),
        ),
        # handled spellings (QA-REFUTES C02 for these)
        "catalog_case": (
            _target("spark_catalog", [db], "orders"),
            _target("SPARK_CATALOG", [db], "orders"),
        ),
        "namespace_and_name_case_and_blanks": (
            _target(None, [db], "orders"),
            _target(None, [f" {db.upper()} "], " ORDERS "),
        ),
        "namespace_string_vs_list": (
            _target(None, [db], "orders"),
            _target(None, db, "orders"),
        ),
    }


SPELLING_CASES = sorted(
    [
        "catalog_omitted_vs_spark_catalog",
        "catalog_in_namespace_list",
        "blank_catalog_vs_spark_catalog",
        "catalog_case",
        "namespace_and_name_case_and_blanks",
        "namespace_string_vs_list",
    ]
)


@pytest.mark.parametrize("case", SPELLING_CASES)
def test_one_target_spelled_two_ways_is_rejected(case: str, world: World, tmp_path: Path) -> None:
    """Regression for QA defect C02 (fixed) (catalog spellings) / QA-REFUTES C02 (case, blanks, string namespace).

    load-types.md Preconditions: "Each target table is written by only one feed",
    checked at validation (HF-VALIDATION-105). CONFIGURATION.md: an empty catalog is the
    "session default catalog", identifiers are "compared case-insensitively". Two
    FULL_LOAD feeds (different sources, the second depends_on the first) name the same
    physical table: ``spark_catalog`` is the session catalog here, so catalog omitted,
    blank, ``spark_catalog`` and a namespace list starting with ``spark_catalog`` are one
    table. Expected: stage VALIDATION, 105, no change. Observed for the catalog
    spellings: validation passes and the second feed overwrites the first feed's rows.
    """
    _two_sources(world)
    first, second = _spellings(world)[case]
    f1 = feed_yaml("feed_one", "FULL_LOAD", (world.source_db, "s1"), (world.target_db, "x"))
    f2 = feed_yaml(
        "feed_two",
        "FULL_LOAD",
        (world.source_db, "s2"),
        (world.target_db, "x"),
        depends_on=["feed_one"],
    )
    f1["target"], f2["target"] = first, second
    project = ValProject(tmp_path / "project", staging_db=world.staging_db)
    project.add_feed("sales/feed_one.yml", f1)
    project.add_feed("crm/feed_two.yml", f2)

    check_rejected_at_validation(project, world.spark, "HF-VALIDATION-105", label=case)


def _self_feed(world: World, load_type: str, source: dict[str, Any]) -> dict[str, Any]:
    feed = feed_yaml(
        load_type.lower(), load_type, (world.source_db, "src"), (world.source_db, "src")
    )
    feed["source"] = source
    return feed


def _self_project(world: World, tmp_path: Path, load_type: str, spelled: bool) -> ValProject:
    world.create_source(SCHEMA, [(1, "a"), (2, "b")])
    if spelled:  # the same table, spelled with catalog and other letter case
        source = _target("spark_catalog", [world.source_db.upper()], "SRC")
    else:
        source = _target(None, [world.source_db], "src")
    project = ValProject(tmp_path / "project", staging_db=world.staging_db)
    project.add_feed("sales/self_feed.yml", _self_feed(world, load_type, source))
    return project


def _assert_self_feed_writes_nothing(project: ValProject, world: World, label: str) -> None:
    spark: SparkSession = world.spark
    before = capture_catalog(spark)

    outcome = run_project(project, spark)

    after = capture_catalog(spark)
    assert_catalog_unchanged(before, after, label)
    assert outcome.error is not None or (
        outcome.result is not None and not outcome.result.success
    ), f"{label}: the run reported success: {outcome.describe()}"


@pytest.mark.parametrize("spelled", [False, True], ids=["same_spelling", "other_spelling"])
def test_full_load_whose_target_is_its_own_source_writes_nothing(
    spelled: bool, world: World, tmp_path: Path
) -> None:
    """Regression for QA defect C04 (fixed): a FULL_LOAD feed that writes its own source passes and overwrites it.

    Invariant, not stated in docs: a run never rewrites the table a feed reads. Every
    load pins and reads the source (load-types.md step 1 "Pin the source version") and
    FULL_LOAD makes the target "An exact copy of the source"; a target that is the
    source is a configuration error. CONFIGURATION.md compares identifiers
    case-insensitively, so ``spark_catalog.SRC_DB.SRC`` is the same table as
    ``src_db.src``. load-types.md: "FULL_LOAD still replaces an existing target that has
    no handuflow.loadType", which here is the source itself. Expected: the run is
    refused (preferably at VALIDATION; no code is documented) and the whole catalog, the
    source included, is unchanged. Observed: the run succeeds and replaces the source
    with __x_* columns and handuflow.* properties.
    """
    project = _self_project(world, tmp_path, "FULL_LOAD", spelled)

    _assert_self_feed_writes_nothing(project, world, f"FULL_LOAD spelled={spelled}")


@pytest.mark.parametrize("load_type", ["APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2"])
def test_other_load_type_whose_target_is_its_own_source_writes_nothing(
    load_type: str, world: World, tmp_path: Path
) -> None:
    """QA-REFUTES C04 for APPEND_LOAD, INCREMENTAL_CDC and SCD_TYPE_2 (data is safe).

    Same invariant as above. load-types.md Preconditions: "An existing target without
    handuflow.loadType is not reused | APPEND_LOAD, INCREMENTAL_CDC, SCD_TYPE_2 | load |
    TARGET_NOT_MANAGED", so the run fails at load time (HF-DISPATCH-002) and nothing is
    written. Validation does not reject it, so the stop is late, but the source is
    untouched.
    """
    project = _self_project(world, tmp_path, load_type, spelled=False)

    _assert_self_feed_writes_nothing(project, world, load_type)
