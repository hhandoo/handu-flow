"""Invalid feed YAML documents are rejected at stage VALIDATION and change nothing.

Every project here has one valid FULL_LOAD feed (``good_feed``) next to the broken file,
so a run that got past validation would create the good feed's target: the catalog
oracle (every database, table, row, property and commit) would then show it.

Contract: CONFIGURATION.md, introduction: "Orchestrator.run() validates the directory,
config.ini and every feed before it reads any data. Each rule below is enforced by a
validation [...]; a violation stops the run with stage VALIDATION and an HF-VALIDATION-*
code". ERROR_CODES.md: HF-VALIDATION-065 "Feed configuration YAML file is invalid.",
HF-VALIDATION-099 "Feed configuration YAML file is not valid UTF-8."
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from hf_qa_helpers import assert_same_rows, snapshot, table_rows
from hf_qa_validation_support import (
    Names,
    assert_catalog_unchanged,
    bad_feed,
    capture_catalog,
    check_rejected_at_validation,
    failure_codes,
    good_feed,
    run_project,
    validation_failures,
)
from pyspark.sql import SparkSession


def _template_text(names: Names) -> str:
    return yaml.safe_dump(bad_feed(names), sort_keys=False)


def _syntax_error(names: Names, tmp: Path) -> bytes:
    return (
        b"feed_meta: {unique_identifier: bad_feed, vacuum_hours: 168\n"
        b"load_details: {type: FULL_LOAD}\n"
    )


def _tab_indentation(names: Names, tmp: Path) -> bytes:
    lines = _template_text(names).splitlines()
    return (
        "\n".join(
            "\t" * ((len(line) - len(line.lstrip(" "))) // 2) + line.lstrip(" ") for line in lines
        )
        + "\n"
    ).encode()


def _top_level_list(names: Names, tmp: Path) -> bytes:
    return yaml.safe_dump([bad_feed(names)], sort_keys=False).encode()


def _empty_file(names: Names, tmp: Path) -> bytes:
    return b""


def _comment_only(names: Names, tmp: Path) -> bytes:
    return b"# this feed was not written yet\n"


def _null_document(names: Names, tmp: Path) -> bytes:
    return b"~\n"


def _scalar_document(names: Names, tmp: Path) -> bytes:
    return b"bad_feed\n"


def _two_documents(names: Names, tmp: Path) -> bytes:
    return (_template_text(names) + "---\n" + _template_text(names)).encode()


def _python_object_tag(names: Names, tmp: Path) -> bytes:
    marker = tmp / "yaml_tag_executed"
    text = _template_text(names) + f'extra: !!python/object/apply:os.mkdir ["{marker}"]\n'
    return text.encode()


def _not_utf8(names: Names, tmp: Path) -> bytes:
    return _template_text(names).replace("bad_feed", "bad_feed_caf\u00e9").encode("latin-1")


def _impossible_date(names: Names, tmp: Path) -> bytes:
    return (_template_text(names) + "extra: 2024-02-30\n").encode()


def _nested_too_deep(names: Names, tmp: Path) -> bytes:
    return (_template_text(names) + "extra: " + "[" * 5000 + "]" * 5000 + "\n").encode()


YAML_CASES = {
    "impossible_date": (_impossible_date, "HF-VALIDATION-065"),
    "nested_too_deep": (_nested_too_deep, "HF-VALIDATION-065"),
    "syntax_error": (_syntax_error, "HF-VALIDATION-065"),
    "tab_indentation": (_tab_indentation, "HF-VALIDATION-065"),
    "top_level_list": (_top_level_list, "HF-VALIDATION-065"),
    "empty_file": (_empty_file, "HF-VALIDATION-065"),
    "comment_only": (_comment_only, "HF-VALIDATION-065"),
    "null_document": (_null_document, "HF-VALIDATION-065"),
    "scalar_document": (_scalar_document, "HF-VALIDATION-065"),
    "two_documents": (_two_documents, "HF-VALIDATION-065"),
    "python_object_tag": (_python_object_tag, "HF-VALIDATION-065"),
    "not_utf8": (_not_utf8, "HF-VALIDATION-099"),
}


@pytest.mark.parametrize("case", sorted(YAML_CASES))
def test_invalid_yaml_document_is_rejected_at_validation(
    case: str, names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """A feed file that is not one YAML mapping stops the run at stage VALIDATION.

    CONFIGURATION.md (introduction): a violation "stops the run with stage VALIDATION
    and an HF-VALIDATION-* code"; README: "An invalid project stops before any data is
    read or written." Codes from ERROR_CODES.md (065 invalid YAML, 099 not UTF-8).
    The python tag case also proves no object was constructed (yaml.safe_load).
    """
    build, expected_code = YAML_CASES[case]
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    project.raw_files["feed_configuration/sales/bad_feed.yml"] = build(names, tmp_path)

    check_rejected_at_validation(project, val_spark, expected_code, label=case)

    assert not (tmp_path / "yaml_tag_executed").exists(), "a YAML python tag was executed"


def test_a_feed_file_that_cannot_be_read_is_named(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """HF-VALIDATION-064 existed but was never raised: the run said "unexpected error"."""

    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    root = project.write()
    (root / "feed_configuration" / "sales" / "gone.yml").symlink_to(tmp_path / "missing.yml")
    failures = validation_failures(root, val_spark)
    assert failures and set(failure_codes(failures).values()) == {"HF-VALIDATION-064"}
    assert all("gone.yml" in error.message for error in failures.values())


def test_tab_indented_value_is_not_a_yaml_error(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Control for the tab case: a tab inside a quoted value is legal YAML and loads.

    Guards the tab_indentation case against a false positive (the rejection must come
    from the indentation, not from any tab). Invariant, not stated in docs.
    """
    feed = good_feed(names)
    feed["feed_meta"]["pipeline"] = "nightly\tbatch"
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", feed)

    outcome = run_project(project, val_spark)

    assert outcome.error is None and outcome.result is not None, outcome.describe()
    assert outcome.result.success, outcome.describe()
    assert len(table_rows(val_spark, f"{names.target_db}.good_tgt")) == 4


def test_duplicate_yaml_keys_are_rejected(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Regression for QA defect NEW-validation-1 (fixed): duplicate mapping keys were resolved.

    YAML 1.2.2, 3.2.1.1: "The content of a mapping node is an unordered set of key/value
    node pairs, with the restriction that each of the keys is unique." A feed file with
    two ``target`` blocks is therefore not a valid YAML document; ERROR_CODES.md
    HF-VALIDATION-065 "Feed configuration YAML file is invalid." and CONFIGURATION.md
    (introduction) require the run to stop at stage VALIDATION.

    PyYAML's safe_load keeps the last value, so validation, the DQ manager and the loader
    all read the *second* target while a reviewer of the file sees the first one:
    the run writes a table nobody reviewed.
    """
    reviewed = bad_feed(names, target="reviewed_tgt")
    text = yaml.safe_dump(reviewed, sort_keys=False)
    shadow = (
        "target:\n"
        "  catalog: null\n"
        f"  namespace: [{names.target_db}]\n"
        "  name: shadow_tgt\n"
        "  format: delta\n"
    )
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    project.raw_files["feed_configuration/sales/bad_feed.yml"] = (text + shadow).encode()

    check_rejected_at_validation(project, val_spark, "HF-VALIDATION-065", label="dup keys")


def test_yaml_anchor_and_alias_are_plain_yaml(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Control: anchors/aliases are valid YAML and a feed using them loads normally.

    Invariant, not stated in docs: valid YAML features must not be rejected; the load
    must equal the pinned source snapshot (business columns).
    """
    text = (
        "feed_meta: {unique_identifier: good_feed, vacuum_hours: 168}\n"
        "load_details: {type: FULL_LOAD}\n"
        f"source: &src {{catalog: null, namespace: [{names.source_db}], name: src, "
        "format: delta}\n"
        f"target: {{catalog: null, namespace: [{names.target_db}], name: good_tgt, "
        "format: delta}\n"
        "feed_specs: {primary_key: id}\n"
        "data_quality_checks:\n"
        "  - &grp {check_group_identifier: g1, description: ids, run_type: POST_LOAD,\n"
        "          column: id, checks: [{name: null_check}]}\n"
    )
    project = names.project(tmp_path / "project")
    project.raw_files["feed_configuration/sales/good_feed.yml"] = text.encode()
    before = capture_catalog(val_spark)

    outcome = run_project(project, val_spark)

    assert outcome.error is None and outcome.result is not None, outcome.describe()
    assert outcome.result.success, outcome.describe()
    after = capture_catalog(val_spark)
    # only the target and staging databases are new
    assert set(after) - set(before) == {names.target_db, names.staging_db}
    assert_catalog_unchanged(before, {k: after[k] for k in before}, "anchors")
    assert_same_rows(
        snapshot(val_spark, f"{names.source_db}.src"),
        table_rows(val_spark, f"{names.target_db}.good_tgt"),
        ["id", "name"],
    )
