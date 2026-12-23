"""Faults in step 5 (writing the staging table), for all four load types, then a retry.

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
    assert_retry_recovers,
    assert_staging_change_set,
    assert_untouched,
)
from hf_qa_failure_faults import (
    FAILED_RUN,
    INITIAL_RUN,
    LOAD_TYPES,
    Injected,
    Rig,
    TaskFault,
    chain_text,
    fault_before_staging,
    fault_during_staging_write,
)


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_fault_before_staging_creation(make_rig: Callable[..., Rig], load_type: str) -> None:
    """Fault at the start of step 5 (creating the staging namespace fails).

    Expected (docs, steps 3-6 above): nothing is committed to the target; the previous
    staging table is still there (step 5 never dropped it); the injected error propagates
    unchanged; the retry reaches the oracle at V with one data commit.
    """

    rig = make_rig(load_type)
    rig.setup()
    before = rig.state()
    version = rig.change()
    with pytest.MonkeyPatch.context() as mp:
        fault_before_staging(mp)
        with pytest.raises(Injected, match="before the staging table is created"):
            rig.load(FAILED_RUN)
    after = rig.state()

    assert_untouched(rig, before, after, "after the failed attempt")
    assert after.staging_exists, "the previous load's staging table should be untouched"
    assert_staging_change_set(
        rig, after.staging_rows, rig.initial_version, INITIAL_RUN, "stale staging"
    )
    assert_retry_recovers(rig, version, after, "before-staging fault")


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_storage_exhausted_during_staging_write(
    make_rig: Callable[..., Rig], task_fault: TaskFault, load_type: str
) -> None:
    """Fault during step 5: a task of the staging write job fails with ENOSPC.

    Expected: the staging table was dropped and is not recreated (no half-written
    staging table is left in the catalog); the target is untouched; the Spark error names
    the cause (ENOSPC); the retry writes staging again and reaches the oracle.
    """

    rig = make_rig(load_type)
    rig.setup()
    before = rig.state()
    version = rig.change()
    with pytest.MonkeyPatch.context() as mp:
        fault_during_staging_write(mp, task_fault)
        with pytest.raises(Exception) as info:
            rig.load(FAILED_RUN)
    task_fault.disarm()
    assert TaskFault.ENOSPC_MESSAGE in chain_text(info.value), chain_text(info.value)
    after = rig.state()

    assert_untouched(rig, before, after, "after the failed staging write")
    assert not after.staging_exists, "a failed staging write must not leave a staging table"
    assert_retry_recovers(rig, version, after, "staging-write fault")
