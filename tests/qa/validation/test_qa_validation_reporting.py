"""What a failed validation tells the operator (QA review C08: not a defect).

Contract pinned here:
- ERROR_CODES.md: "Every error handu-flow raises carries a stable code HF-<AREA>-<NNN>,
  a message and keyword context." (what the context must contain is not specified).
- API_REFERENCE.md HanduflowError: code, message, recoverable, context, cause and
  ``to_dict()``.
- API_REFERENCE.md ValidationRunner: "With raise_on_failure=True the first failure is
  raised as ValidationError instead of returned." One result per rule set is the
  documented unit.

Naming every offending file and field in the error, or collecting every violation, is
not documented; the verifier filed it as a usability enhancement. The run log names the
offending file, which these tests also check.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from hf_qa_helpers import close_logger
from hf_qa_validation_support import Names, bad_feed, good_feed
from pyspark.sql import SparkSession

from handuflow.platform.configurator import SystemConfigurator
from handuflow.platform.exceptions.domains.validation import ValidationError
from handuflow.platform.validation import ValidationRunner


def _runner(project_root: Path, spark: SparkSession) -> tuple[ValidationRunner, str]:
    configurator = SystemConfigurator(str(project_root), spark)
    configurator.configure()
    context = configurator.get_configuration_context()
    return ValidationRunner(context), context.default.system_name


def test_validation_error_carries_the_documented_code_and_the_log_names_the_file(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Pins documented behaviour; QA review C08: not a defect, see verifier reasoning.

    One feed has vacuum_hours 1. Oracle: ERROR_CODES.md row HF-VALIDATION-028
    ("feed_meta.vacuum_hours is outside the allowed range") and the documented
    HanduflowError.to_dict() keys. The run log names the offending file.
    """
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    feed = bad_feed(names)
    feed["feed_meta"]["vacuum_hours"] = 1
    project.add_feed("sales/bad_feed.yml", feed)
    project.write()
    runner, system_name = _runner(project.root, val_spark)

    with pytest.raises(ValidationError) as raised:
        runner.run(raise_on_failure=True)
    close_logger(system_name)

    error = raised.value
    assert error.code == "HF-VALIDATION-028"
    details = error.to_dict()
    assert {"code", "message", "recoverable", "context", "cause"} <= set(details)
    assert details["code"] == "HF-VALIDATION-028"
    assert isinstance(details["context"], dict)
    assert "vacuum_hours" in details["message"]
    assert "bad_feed.yml" in project.log_text(), "the log does not name the file"


def test_each_rule_set_reports_its_first_failure(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """Pins documented behaviour; QA review C08: not a defect, see verifier reasoning.

    Two files break the same rule (feed_meta.vacuum_hours: 1 and "x"). Oracle:
    API_REFERENCE.md ValidationRunner - one ValidationResult per rule set, and with
    raise_on_failure=True "the first failure is raised as ValidationError instead of
    returned": the only failed result is the feed_meta rule set, all_passed() is False,
    and the raised error is a HF-VALIDATION-028 whose message is that result's message.
    """
    project = names.project(tmp_path / "project")
    project.add_feed("sales/good_feed.yml", good_feed(names))
    first = bad_feed(names, feed_id="first_bad", target="first_tgt")
    first["feed_meta"]["vacuum_hours"] = 1
    second = bad_feed(names, feed_id="second_bad", target="second_tgt")
    second["feed_meta"]["vacuum_hours"] = "x"
    project.add_feed("crm/first_bad.yml", first)
    project.add_feed("hr/second_bad.yml", second)
    project.write()
    runner, system_name = _runner(project.root, val_spark)

    results = runner.run(raise_on_failure=False)
    assert runner.all_passed() is False
    with pytest.raises(ValidationError) as raised:
        runner.run(raise_on_failure=True)
    close_logger(system_name)

    failed = [r for r in results if not r.passed]
    assert [r.validation_name for r in failed] == ["Enforce Feed Meta"]
    assert len({r.validation_key for r in results}) == len(results)
    assert raised.value.code == "HF-VALIDATION-028"
    assert raised.value.message == failed[0].message
