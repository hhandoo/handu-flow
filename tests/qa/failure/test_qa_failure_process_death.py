"""Hard process death during the FULL_LOAD overwrite and the APPEND_LOAD append.

docs/load-types.md, "The standard load sequence": "6. Load the target from staging in a
single commit." "If a run stops between steps 6 and 7, the next run reads the same change
range again. Every load type is safe to re-run in that case."

A death *during* step 6 (before its commit) must leave the target exactly as the last
successful load left it (Delta commits are atomic), and the next run in a new process
must produce the oracle at V with one data commit. Children (hf_qa_failure_child.py), one
JVM at a time, each with its own warehouse and Derby metastore under tmp_path: prepare
(initial loads + source changes), one child per load type whose step-6 Spark task
SIGKILLs the driver and the JVM and then ``os._exit``s, then the re-run child.
"""

from __future__ import annotations

from typing import Any

import pytest
from hf_qa_failure_deaths import assert_died_and_recovered, run_scenarios

KILLED = ("FULL_LOAD", "APPEND_LOAD")


@pytest.fixture(scope="module")
def deaths(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    return run_scenarios(tmp_path_factory.mktemp("failure_deaths"), KILLED, KILLED)


@pytest.mark.parametrize("load_type", KILLED)
def test_death_during_the_target_write_then_rerun_in_a_new_process(
    deaths: dict[str, Any], load_type: str
) -> None:
    """Driver + JVM killed by a task of the step-6 write (overwrite / append).

    Expected: the process really died (SIGKILL; the load never returned); the dead run
    committed nothing (target operations, handuflow.sourceVersion and rows are those of
    the initial load; staging from step 5 is there); the re-run in a new process makes
    one data commit and one progress commit, its LoadResult counts equal the oracle, and
    the target equals the oracle at V (no duplicate rows, nothing lost).
    """

    assert_died_and_recovered(deaths, load_type)
