"""Feed YAML loading: no object construction, and alias amplification (C62).

Contract:
- SECURITY.md: feed YAML is trusted input, protected like code. Even so, a YAML file must
  be read as data: handu-flow parses every feed with a safe loader (yaml.safe_load) in
  validation, in the load manager and in the data quality manager. A python/* tag must
  be a parse error (HF-VALIDATION invalid YAML), never run code.
- docs/CONFIGURATION.md feed_specs: optimize_command where is a "map of column -> value"
  (a scalar value per column).

Every side effect a malicious tag would have is pointed at the test's tmp_path.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from hf_qa_helpers import Project, World, close_logger, feed_yaml
from hf_qa_security_helpers import record_evidence, run_project, write_project

from handuflow.data_flow_manager.load_manager import LoadManager
from handuflow.data_quality import DataQualityManager
from handuflow.orchestrator.run_result import RunStage
from handuflow.platform.configurator import SystemConfigurator
from handuflow.platform.exceptions.base import HanduflowError
from handuflow.platform.validation import ValidationRunner

SCHEMA = "id INT, name STRING"

TAGS = {
    "object-apply": "!!python/object/apply:os.mkdir [{path!r}]",
    "object-new": "!!python/object/new:pathlib.Path [{path!r}]",
    "name": "!!python/name:os.system",
    "module": "!!python/module:os",
}


def _malicious_project(world: World, tmp_path: Path, tag: str) -> tuple[Project, Path]:
    sentinel = tmp_path / "pwned_dir"
    project = Project(tmp_path / "project", staging_db=world.staging_db)
    project.add_feed(
        "f.yml",
        feed_yaml("f1", "FULL_LOAD", (world.source_db, "src"), (world.target_db, "tgt")),
    )
    root = project.write()
    feed_file = root / "feed_configuration" / "f.yml"
    text = feed_file.read_text(encoding="utf-8")
    payload = TAGS[tag].format(path=str(sentinel))
    assert text.startswith("feed_meta:\n")
    # feed_meta.pipeline is an optional free label (CONFIGURATION.md feed_meta)
    feed_file.write_text(
        text.replace("feed_meta:\n", f"feed_meta:\n  pipeline: {payload}\n", 1),
        encoding="utf-8",
    )
    project.feeds.clear()  # keep the edited file when the project is written again
    return project, sentinel


@pytest.mark.parametrize("tag", sorted(TAGS))
def test_python_tags_are_rejected_by_validation_and_never_executed(
    world: World, tmp_path: Path, tag: str
) -> None:
    """Confirms safe_load-equivalent parsing (no candidate). A feed with a python/* tag
    stops the run at VALIDATION, and the object it describes is never built (the
    os.mkdir sentinel directory does not exist), so the target is never created.
    """
    world.create_source(SCHEMA, [(1, "a")])
    project, sentinel = _malicious_project(world, tmp_path, tag)

    outcome = run_project(project, world.spark)

    assert not sentinel.exists()
    assert outcome.error is None, repr(outcome.error)
    assert outcome.result.stage == RunStage.VALIDATION and not outcome.result.success
    assert not world.spark.catalog.tableExists(world.tgt())


def test_python_tag_is_not_executed_by_load_manager_or_dq_manager_either(
    world: World, tmp_path: Path
) -> None:
    """Confirms safe_load-equivalent parsing in the two readers that run after
    validation (load manager manifest building, data quality manager): each fails with a
    HanduflowError and the os.mkdir payload never runs, even when validation is bypassed.
    """
    world.create_source(SCHEMA, [(1, "a")])
    project, sentinel = _malicious_project(world, tmp_path, "object-apply")
    write_project(project)
    configurator = SystemConfigurator(str(project.root), world.spark)
    context = configurator.configure()
    try:
        with pytest.raises(HanduflowError):
            LoadManager(config_context=context)._LoadManager__generate_manifest_collection()
        dq_error: BaseException | None = None
        try:
            DataQualityManager(context).run("PRE_LOAD")
        except Exception as exc:  # noqa: BLE001 - asserted below
            dq_error = exc
    finally:
        close_logger(project.system_name)

    assert not sentinel.exists()
    assert isinstance(dq_error, HanduflowError), repr(dq_error)


def _alias_bomb(level: int, fanout: int, leaf: str) -> str:
    """An inline flow sequence: each anchor is defined at its first use, no extra keys."""
    if level == 0:
        return f"&a0 {leaf!r}"
    refs = ", ".join([f"*a{level - 1}"] * (fanout - 1))
    return f"&a{level} [{_alias_bomb(level - 1, fanout, leaf)}, {refs}]"


def test_alias_amplified_where_value_is_rejected_by_validation(
    world: World, tmp_path: Path
) -> None:
    """Regression for QA defect C62 (fixed). CONFIGURATION.md: optimize_command where is a "map of column ->
    value". A nested alias chain is not a value. The document below is small (bounded:
    5 levels x fanout 10 = 100,000 leaves, about 1.3 MB once rendered with str(), which is
    what the load manager does to every where value).

    Expected: validation rejects the non-scalar where value. Current code accepts it and
    the load manager expands it into a multi-megabyte string (measured below, recorded in
    evidence/security/c62_alias_amplification.json).
    """
    world.create_source(SCHEMA, [(1, "a")], partitioned_by=())
    levels, fanout, leaf = 5, 10, "abcdefgh"
    bomb = _alias_bomb(levels, fanout, leaf)
    project = Project(tmp_path / "project", staging_db=world.staging_db)
    feed = feed_yaml(
        "f1",
        "FULL_LOAD",
        (world.source_db, "src"),
        (world.target_db, "tgt"),
        partition_columns=["name"],
    )
    project.add_feed("f.yml", feed)
    root = project.write()
    feed_file = root / "feed_configuration" / "f.yml"
    text = feed_file.read_text(encoding="utf-8")
    text = text.replace(
        "  partition_columns:",
        f"  optimize_command:\n    enabled: true\n    where:\n      name: {bomb}\n"
        "  partition_columns:",
    )
    feed_file.write_text(text, encoding="utf-8")
    project.feeds.clear()
    size_on_disk = feed_file.stat().st_size

    # independent measurement with PyYAML alone
    parsed = yaml.safe_load(feed_file.read_text(encoding="utf-8"))
    where_value = parsed["feed_specs"]["optimize_command"]["where"]["name"]
    rendered = len(str(where_value))

    configurator = SystemConfigurator(str(root), world.spark)
    context = configurator.configure()
    try:
        results = ValidationRunner(context).run()
        validation_passed = all(r.passed for r in results)
        manifest_where_len = None
        if validation_passed:
            manifests = LoadManager(
                config_context=context
            )._LoadManager__generate_manifest_collection()
            manifest_where_len = len(manifests[0].feed_specs.optimize_command.where[0]["name"])
    finally:
        close_logger(project.system_name)

    record_evidence(
        "c62_alias_amplification",
        {
            "feed_file_bytes": size_on_disk,
            "levels": levels,
            "fanout": fanout,
            "str_of_where_value_chars": rendered,
            "amplification_factor": round(rendered / size_on_disk, 1),
            "validation_passed": validation_passed,
            "manifest_where_value_chars": manifest_where_len,
        },
    )
    assert rendered > 1_000_000  # the measurement itself (bounded, ~1.3 MB)
    assert not validation_passed, (
        f"validation accepted a {size_on_disk}-byte feed whose where value expands to "
        f"{rendered:,} characters (manifest value: {manifest_where_len})"
    )
