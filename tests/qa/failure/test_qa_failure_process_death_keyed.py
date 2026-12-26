"""SCD_TYPE_2 MERGE death, a read-only warehouse sub-folder and a stopped SparkSession.

docs/load-types.md, "The standard load sequence": "6. Load the target from staging in a
single commit." "If a run stops between steps 6 and 7, the next run reads the same change
range again. Every load type is safe to re-run in that case."

Children (hf_qa_failure_child.py), one JVM at a time, own warehouse and Derby metastore:
- prepare: initial loads and source changes for INCREMENTAL_CDC and SCD_TYPE_2; then the
  INCREMENTAL_CDC load with its target's ``_delta_log`` folder immutable (``chattr +i`` as root, write bits removed otherwise;
  a filesystem permission failure of a warehouse sub-folder, even for root), then the
  same load with ``SparkSession.stop()`` called between steps 5 and 6;
- kill SCD_TYPE_2: a task of the MERGE SIGKILLs the driver and the JVM;
- rerun: both loads again in a new process, checked with the oracle.
"""

from __future__ import annotations

import os
from typing import Any

import pytest
from hf_qa_failure_deaths import assert_died_and_recovered, run_scenarios


@pytest.fixture(scope="module")
def deaths(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    return run_scenarios(
        tmp_path_factory.mktemp("failure_deaths_keyed"),
        ("INCREMENTAL_CDC", "SCD_TYPE_2"),
        ("SCD_TYPE_2",),
    )


def test_death_during_the_scd2_merge_then_rerun_in_a_new_process(deaths: dict[str, Any]) -> None:
    """Driver + JVM killed by a task of the SCD_TYPE_2 MERGE (before its commit).

    Expected: as for the other step-6 deaths; in addition the SCD2 history after the
    re-run is exactly one closed version per changed or deleted key and one current row
    per live key (checked by assert_target_matches against expected_scd2_history).
    """

    assert_died_and_recovered(deaths, "SCD_TYPE_2")


def test_read_only_target_log_folder_fails_the_load_without_a_commit(
    deaths: dict[str, Any],
) -> None:
    """The INCREMENTAL_CDC target's ``_delta_log`` folder cannot be written (permissions).

    Expected (invariant, not stated in docs): the load raises (it does not report
    success), the error names the cause, nothing is committed (target operations and
    handuflow.sourceVersion unchanged); with the permission restored the re-run in a new
    process recovers to the oracle at V.
    """

    prepared = deaths["prepare"]
    read_only = prepared["read_only_log_dir"]
    error = read_only["error"]
    assert error["raised"], error
    # chattr +i (root) and missing write bits (any other user) give different messages.
    cause = "Operation not permitted" if os.geteuid() == 0 else "Permission denied"
    assert "_delta_log" in error["chain"] and cause in error["chain"], error
    initial = prepared["rigs"]["INCREMENTAL_CDC"]
    assert read_only["after"]["ops"] == initial["after_initial"]["ops"]
    assert read_only["after"]["source_version"] == str(initial["initial_version"])
    entry = deaths["rerun"]["INCREMENTAL_CDC"]
    assert entry["target_as_initial"] == "ok", entry["target_as_initial"]
    assert entry["retry"] == "ok", entry["retry"]


def test_spark_session_stopped_during_the_load_fails_it_without_a_commit(
    deaths: dict[str, Any],
) -> None:
    """``SparkSession.stop()`` between steps 5 and 6 (the session goes away mid-load).

    Expected (invariant, not stated in docs): the load raises rather than reporting
    success, nothing is committed to the target (checked in the next process), and the
    re-run in a new process recovers to the oracle at V.
    """

    stopped = deaths["prepare"]["session_stopped"]["error"]
    assert stopped["raised"], stopped
    initial = deaths["prepare"]["rigs"]["INCREMENTAL_CDC"]
    entry = deaths["rerun"]["INCREMENTAL_CDC"]
    assert entry["before"]["ops"] == initial["after_initial"]["ops"]
    assert entry["before"]["source_version"] == str(initial["initial_version"])
    assert entry["retry"] == "ok", entry["retry"]
