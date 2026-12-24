"""Invalid config.ini files: never modify data, and stop the run at stage VALIDATION.

Every project has one valid FULL_LOAD feed, so a run that wrongly got past
configuration and validation would create its target and staging tables.

Contract:
- CONFIGURATION.md, introduction: "Orchestrator.run() validates the directory,
  config.ini and every feed before it reads any data. Each rule below is enforced by a
  validation [...]; a violation stops the run with stage VALIDATION and an
  HF-VALIDATION-* code". The [DEFAULT], [STAGING_LAYER] and [LOGGING] tables list the
  required keys, and [LOGGING] type is "standard [...] or rotating".
- ARCHITECTURE.md, Run lifecycle 2: "Any failure -> RunResult(success=False,
  stage=VALIDATION)".
- API_REFERENCE.md, RunResult: "run_id: UUID4 of the run; None if configuration failed
  first" (a configuration failure is reported as a RunResult).
- API_REFERENCE.md also says of SystemConfigurator: "A missing or invalid config.ini
  raises ConfigurationError". That describes the configurator, not Orchestrator.run();
  the two statements conflict for Orchestrator.run() (candidate C07).
- ERROR_CODES.md: HF-VALIDATION-003, 007, 014 .. 022 for config.ini problems.
"""

from __future__ import annotations

import codecs
from collections.abc import Callable
from pathlib import Path

import pytest
from hf_qa_helpers import assert_same_rows, snapshot, table_rows
from hf_qa_validation_support import (
    Names,
    ValProject,
    assert_catalog_unchanged,
    capture_catalog,
    check_rejected_at_validation,
    default_config_sections,
    good_feed,
    render_ini,
    run_project,
)
from pyspark.sql import SparkSession

from handuflow.orchestrator.run_result import RunStage

Sections = dict[str, dict[str, str]]


def _drop(section: str, key: str | None = None) -> Callable[[Sections], None]:
    def edit(sections: Sections) -> None:
        if key is None:
            del sections[section]
        else:
            del sections[section][key]

    return edit


def _set(section: str, key: str, value: str) -> Callable[[Sections], None]:
    def edit(sections: Sections) -> None:
        sections[section][key] = value

    return edit


def _apply(project: ValProject, case: str) -> None:
    kind, payload, _ = CONFIG_CASES[case]
    if kind == "edit":
        project.edit_config(payload)
    elif kind == "text":
        project.config_text = payload(project)
    elif kind == "remove":
        project.remove_config = True


def _no_section_header(project: ValProject) -> str:
    return (
        "system_name = " + project.system_name + "\n" + render_ini(default_config_sections(project))
    )


def _duplicate_section(project: ValProject) -> str:
    text = render_ini(default_config_sections(project))
    return text + "[LOGGING]\ntype = rotating\n"


def _duplicate_key(project: ValProject) -> str:
    sections = default_config_sections(project)
    text = render_ini(sections)
    return text.replace("type = standard\n", "type = standard\ntype = rotating\n")


# case id -> (kind, payload, documented HF-VALIDATION code or None when no code exists)
CONFIG_CASES: dict[str, tuple[str, object, str | None]] = {
    "missing_config_ini": ("remove", None, "HF-VALIDATION-003"),
    "ini_without_section_header": ("text", _no_section_header, "HF-VALIDATION-007"),
    "duplicate_section": ("text", _duplicate_section, "HF-VALIDATION-007"),
    "duplicate_key": ("text", _duplicate_key, "HF-VALIDATION-007"),
    "missing_system_name": ("edit", _drop("DEFAULT", "system_name"), "HF-VALIDATION-014"),
    "blank_system_name": ("edit", _set("DEFAULT", "system_name", ""), "HF-VALIDATION-014"),
    "illegal_system_name": (
        "edit",
        _set("DEFAULT", "system_name", "HFQA-bad-name"),
        "HF-VALIDATION-015",
    ),
    "missing_environment": ("edit", _drop("DEFAULT", "environment"), "HF-VALIDATION-016"),
    "blank_environment": ("edit", _set("DEFAULT", "environment", ""), "HF-VALIDATION-016"),
    "missing_logging_section": ("edit", _drop("LOGGING"), "HF-VALIDATION-017"),
    "missing_logging_type": ("edit", _drop("LOGGING", "type"), "HF-VALIDATION-017"),
    "blank_logging_type": ("edit", _set("LOGGING", "type", ""), "HF-VALIDATION-017"),
    "unknown_logging_type": ("edit", _set("LOGGING", "type", "syslog"), "HF-VALIDATION-018"),
    "missing_log_directory_name": (
        "edit",
        _drop("LOGGING", "log_directory_name"),
        "HF-VALIDATION-019",
    ),
    "blank_log_directory_name": (
        "edit",
        _set("LOGGING", "log_directory_name", ""),
        "HF-VALIDATION-019",
    ),
    "missing_log_file_name": ("edit", _drop("LOGGING", "log_file_name"), "HF-VALIDATION-020"),
    "blank_log_file_name": ("edit", _set("LOGGING", "log_file_name", ""), "HF-VALIDATION-020"),
    "missing_default_log_level": (
        "edit",
        _drop("LOGGING", "default_log_level"),
        "HF-VALIDATION-021",
    ),
    "blank_default_log_level": (
        "edit",
        _set("LOGGING", "default_log_level", ""),
        "HF-VALIDATION-021",
    ),
    "default_log_level_not_integer": (
        "edit",
        _set("LOGGING", "default_log_level", "verbose"),
        "HF-VALIDATION-022",
    ),
    "max_bytes_not_integer": ("edit", _set("LOGGING", "max_bytes", "big"), "HF-VALIDATION-022"),
    "backup_count_not_integer": (
        "edit",
        _set("LOGGING", "backup_count", "five"),
        "HF-VALIDATION-022",
    ),
    "log_retention_days_not_integer": (
        "edit",
        _set("LOGGING", "log_retention_days", "week"),
        "HF-VALIDATION-022",
    ),
    "missing_staging_layer_section": ("edit", _drop("STAGING_LAYER"), None),
    "missing_staging_format": ("edit", _drop("STAGING_LAYER", "format"), None),
    "missing_staging_table_prefix": ("edit", _drop("STAGING_LAYER", "table_prefix"), None),
    "blank_staging_namespace": (
        "edit",
        _set("STAGING_LAYER", "namespace_comma_separated", ""),
        None,
    ),
    "blank_staging_format": ("edit", _set("STAGING_LAYER", "format", ""), None),
}


def _project(names: Names, tmp_path: Path, case: str) -> ValProject:
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    _apply(project, case)
    return project


@pytest.mark.usefixtures("root_logger_guard")
@pytest.mark.parametrize("case", sorted(CONFIG_CASES))
def test_config_ini_problem_changes_nothing(
    case: str, names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """An invalid config.ini never lets the run read or write data.

    README, "Why handu-flow": "An invalid project stops before any data is read or
    written." CONFIGURATION.md lists every key of the three sections as required (and
    LOGGING.type as standard/rotating). Asserted: the run is rejected (returns
    success=False or raises a HanduflowError) and no database, table, row, property or
    Delta commit changed. (blank_staging_format: Regression for QA defect C07 (fixed);
    STAGING_LAYER was never validated, so an empty required value was not rejected.)
    """
    project = _project(names, tmp_path, case)
    before = capture_catalog(val_spark)

    outcome = run_project(project, val_spark)

    after = capture_catalog(val_spark)
    assert_catalog_unchanged(before, after, case)
    assert outcome.rejected, f"{case}: the run was not rejected: {outcome.describe()}"


# blank_staging_format is not rejected at all and loads; it fails (and is reported) in
# test_config_ini_problem_changes_nothing, so it is not run a second time here.
STOP_CASES = sorted(set(CONFIG_CASES) - {"blank_staging_format"})


@pytest.mark.usefixtures("root_logger_guard")
@pytest.mark.parametrize("case", STOP_CASES)
def test_config_ini_problem_stops_run_at_validation(
    case: str, names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """QA-DEFECT C07 (for the cases the configurator rejects before validation runs).

    CONFIGURATION.md (introduction): every rule "is enforced by a validation [...]; a
    violation stops the run with stage VALIDATION and an HF-VALIDATION-* code".
    ARCHITECTURE.md lifecycle step 2: "Any failure -> RunResult(success=False,
    stage=VALIDATION)". API_REFERENCE.md: RunResult.run_id is "None if configuration
    failed first", i.e. a configuration failure is still returned as a RunResult.
    ERROR_CODES.md documents HF-VALIDATION-003/007/014..022 for exactly these keys; for
    [STAGING_LAYER] no code exists, so any HF-VALIDATION code is accepted.

    Cases whose problem is first seen by SystemConfigurator raise ConfigurationError
    (HF-CONFIGURATION-002/003) from Orchestrator.run() instead, so the documented
    HF-VALIDATION codes for them are unreachable; [STAGING_LAYER] values are not
    validated at all.
    """
    project = _project(names, tmp_path, case)
    _, _, expected_code = CONFIG_CASES[case]

    check_rejected_at_validation(project, val_spark, expected_code, label=case)


def test_config_ini_with_utf8_bom_runs(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Regression for QA defect C07 (fixed, BOM part): validation rejected a UTF-8 BOM.

    Invariant, not stated in docs: the configurator and validation must agree on whether
    a config.ini is readable. The configurator decodes config.ini as utf-8-sig (and the
    existing suite asserts a BOM file "should load",
    tests/integration/platform/configurator/test_configurator_read_config.py::
    test_utf8_bom_config_is_accepted), so a BOM-prefixed but otherwise valid project
    must run to COMPLETED, its FULL_LOAD target equal to the pinned source snapshot.
    """
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    project.config_text = codecs.BOM_UTF8 + render_ini(default_config_sections(project)).encode()

    outcome = run_project(project, val_spark)

    assert outcome.error is None and outcome.result is not None, outcome.describe()
    assert outcome.result.stage == RunStage.COMPLETED, outcome.describe()
    assert_same_rows(
        snapshot(val_spark, f"{names.source_db}.src"),
        table_rows(val_spark, f"{names.target_db}.good_tgt"),
        ["id", "name"],
    )
