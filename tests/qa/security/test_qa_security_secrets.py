"""Secret-looking values in configuration and Spark conf must not reach the logs.

Contract: SECURITY.md "handu-flow ... does not open network ports or store credentials".
docs/CONFIGURATION.md [LOGGING]: one log file per run under the project. Invariant, not
stated in docs: values handu-flow does not need (an unrelated config.ini key, a Spark
conf entry) are never written to the log file or to stdout, at DEBUG level, on a
successful run and on a failed one. The secret is a synthetic marker.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from hf_qa_helpers import Project, World, feed_yaml
from hf_qa_security_helpers import FAKE_SECRET, all_text_under, exception_chain_text, run_project
from pyspark.sql import SparkSession

SPARK_KEY = "spark.hfqa.security.password"


@pytest.fixture
def secret_spark_conf(small_spark: SparkSession) -> Iterator[None]:
    small_spark.conf.set(SPARK_KEY, FAKE_SECRET)
    yield
    small_spark.conf.unset(SPARK_KEY)


@pytest.mark.parametrize("scenario", ["success", "load-failure"])
def test_unrelated_secret_values_do_not_appear_in_logs(
    world: World, tmp_path: Path, capfd, secret_spark_conf: None, scenario: str
) -> None:
    """QA-REFUTES (no candidate): neither the config.ini key ``api_token`` nor the Spark
    conf entry holding the marker is logged, at DEBUG, on a successful run and on a run
    whose load fails (source missing: the error path logs tracebacks).
    """
    if scenario == "success":
        world.create_source("id INT, name STRING", [(1, "a"), (2, "b")])
    project = Project(tmp_path / "project", staging_db=world.staging_db)
    project.add_feed(
        "f.yml",
        feed_yaml(
            "f1",
            "FULL_LOAD",
            (world.source_db, "src"),
            (world.target_db, "tgt"),
            checks=[
                {
                    "check_group_identifier": "f1_post",
                    "description": "ids present",
                    "run_type": "POST_LOAD",
                    "column": "id",
                    "checks": [{"name": "null_check"}],
                }
            ],
        ),
    )

    outcome = run_project(
        project,
        world.spark,
        {
            "DEFAULT": {"api_token": FAKE_SECRET},
            "LOGGING": {"default_log_level": "10"},
        },
    )
    captured = capfd.readouterr()

    if scenario == "success":
        assert outcome.error is None and outcome.result.success, outcome
    else:
        assert outcome.error is not None or not outcome.result.success, outcome
    logs = all_text_under(tmp_path / "project" / "logs")
    assert logs, "no log produced"
    assert FAKE_SECRET not in logs
    assert FAKE_SECRET not in captured.out + captured.err
    assert FAKE_SECRET not in exception_chain_text(outcome.error)
