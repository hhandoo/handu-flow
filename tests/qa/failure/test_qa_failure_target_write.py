"""Faults after staging and during the target write (step 6), all four load types, then a retry.

docs/load-types.md, "The standard load sequence":
  5. "Write the staging table. ... dropped and rewritten with this load's change set plus
     the metadata columns. Staging is always complete before the target is touched."
  6. "Load the target from staging, and only from staging, in a single Delta commit".
  3. "Any failure stops the load before anything is written."
docs/ARCHITECTURE.md, "Concurrency and consistency": "Each feed's target is written in a
single Delta commit, so a target is never left half-written."

For every fault point the test records and asserts: what was committed to the target
(Delta history), what was not (properties, rows), what state remains (staging table), how
the failure surfaced (exception and message), and that a re-run with the fault removed
reaches the independent oracle (source snapshot at V via time travel), with one data
commit, no duplicates, no lost rows and, for SCD_TYPE_2, a correct history.
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from hf_qa_failure_checks import (
    assert_initial_retry_recovers,
    assert_retry_recovers,
    assert_staging_change_set,
    assert_untouched,
)
from hf_qa_failure_faults import (
    BASE_ROWS,
    FAILED_RUN,
    LOAD_TYPES,
    SCHEMA,
    Injected,
    Rig,
    TaskFault,
    chain_text,
    fault_after_staging,
    fault_during_target_write,
)
from hf_qa_helpers import latest_version, snapshot


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_fault_after_staging_completed(make_rig: Callable[..., Rig], load_type: str) -> None:
    """Fault between step 5 and step 6: staging is complete, the target is not yet touched.

    Expected: the staging table holds this load's complete change set (step 5: "Staging is
    always complete before the target is touched"); nothing is committed to the target;
    the retry rewrites staging and reaches the oracle.
    """

    rig = make_rig(load_type)
    rig.setup()
    before = rig.state()
    version = rig.change()
    with pytest.MonkeyPatch.context() as mp:
        fault_after_staging(mp)
        with pytest.raises(Injected, match="after the staging table was written"):
            rig.load(FAILED_RUN)
    after = rig.state()

    assert_untouched(rig, before, after, "after the post-staging fault")
    assert after.staging_exists
    assert_staging_change_set(rig, after.staging_rows, version, FAILED_RUN, "complete staging")
    assert_retry_recovers(rig, version, after, "post-staging fault")


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_task_failure_during_target_write(
    make_rig: Callable[..., Rig], task_fault: TaskFault, load_type: str
) -> None:
    """Fault during step 6: a task of the target overwrite / append / MERGE job fails.

    Expected (single Delta commit): the half-done job commits nothing, so the target keeps
    its versions, properties and rows; staging holds the complete change set; the Spark
    error carries the task failure; the retry reaches the oracle with exactly one commit.
    """

    rig = make_rig(load_type)
    rig.setup()
    before = rig.state()
    version = rig.change()
    with pytest.MonkeyPatch.context() as mp:
        fault_during_target_write(mp, task_fault)
        with pytest.raises(Exception) as info:
            rig.load(FAILED_RUN)
    task_fault.disarm()
    assert TaskFault.MESSAGE in chain_text(info.value), chain_text(info.value)
    after = rig.state()

    assert_untouched(rig, before, after, "after the failed target write")
    assert after.staging_exists
    assert_staging_change_set(rig, after.staging_rows, version, FAILED_RUN, "staging")
    assert_retry_recovers(rig, version, after, "target-write fault")


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_task_failure_while_creating_the_target(
    make_rig: Callable[..., Rig], task_fault: TaskFault, load_type: str
) -> None:
    """Fault during step 6 of an initial load: the job creating the target fails.

    Expected: no target table is registered and no target commit exists (files the
    aborted job left in the location must not block the retry); the retry does the
    initial load: target == snapshot at V, properties in the creating commit (docs,
    Reference: "An initial load creates the target with these properties in the same
    commit as its data").
    """

    rig = make_rig(load_type)
    rig.world.create_source(SCHEMA, BASE_ROWS)
    rig.initial_version = latest_version(rig.spark, rig.src)
    rig.initial_rows = snapshot(rig.spark, rig.src, rig.initial_version)
    with pytest.MonkeyPatch.context() as mp:
        fault_during_target_write(mp, task_fault)
        with pytest.raises(Exception) as info:
            rig.load(FAILED_RUN)
    task_fault.disarm()
    assert TaskFault.MESSAGE in chain_text(info.value), chain_text(info.value)
    assert not rig.spark.catalog.tableExists(rig.tgt), "the failed create registered a target"
    assert rig.spark.catalog.tableExists(rig.staging.replace("`", "")), "staging was complete"
    assert_initial_retry_recovers(rig, "initial create fault")
