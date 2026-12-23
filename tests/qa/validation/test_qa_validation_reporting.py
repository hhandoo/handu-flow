"""What a failed validation tells the operator (C08).

Contract:
- ERROR_CODES.md: "Every error handu-flow raises carries a stable code HF-<AREA>-<NNN>,
  a message and keyword context."; API_REFERENCE.md HanduflowError: "context: dict #
  keyword context given when raised".
- API_REFERENCE.md ValidationRunner: "With raise_on_failure=True the first failure is
  raised as ValidationError instead of returned." (one failure per rule set is the
  documented unit; the content of the context is not specified).
- The load-time manifest errors of the same feed fields (HF-MANIFEST-003/004) carry
  ``file`` and ``field`` in their context, which shows the intended level of detail.

Invariant, not stated in docs: the result of a failed validation identifies the
offending feed file and field, and every invalid file, so an operator can fix the
project without reading the log. The log line is checked too (it does name the file).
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


def test_validation_error_names_the_offending_file_and_field(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """QA-DEFECT C08: the ValidationError has no file or field in its context.

    ERROR_CODES.md: every error carries "a message and keyword context". One feed has
    vacuum_hours 1 (HF-VALIDATION-028). Expected: the raised error's to_dict() (code,
    message, context) names the file ``bad_feed.yml`` and the field ``vacuum_hours``.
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
    assert "bad_feed.yml" in project.log_text(), "the log does not name the file"
    details = repr(error.to_dict())
    assert "vacuum_hours" in details
    assert "bad_feed.yml" in details, f"the error does not name the offending file: {details}"


def test_every_invalid_feed_file_is_reported(
    names: Names, tmp_path: Path, val_spark: SparkSession
) -> None:
    """QA-DEFECT C08: only the first invalid file of a rule set is reported.

    Two files break the same rule (feed_meta.vacuum_hours: 1 and "x"). Expected: the
    returned ValidationResults of the run, or the raised error, name both files.
    Observed: each rule set stops at its first violation, in directory-listing order,
    with the generic catalog message.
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
    with pytest.raises(ValidationError) as raised:
        runner.run(raise_on_failure=True)
    close_logger(system_name)

    failed = [r for r in results if not r.passed]
    assert [r.validation_name for r in failed] == ["Enforce Feed Meta"]
    reported = repr([r.message for r in failed]) + repr(raised.value.to_dict())
    missing = [name for name in ("first_bad.yml", "second_bad.yml") if name not in reported]
    assert not missing, f"invalid files not reported: {missing}; reported: {reported}"
