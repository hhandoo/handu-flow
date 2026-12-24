"""The load strategies read the run snapshot's pinned source version (C18)."""

from __future__ import annotations

import pytest
from hf_lease_load_helpers import LOAD_TYPES, LeaseLoadRig

from handuflow.platform.exceptions import DataFlowError, LoadErrors


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_the_load_reads_the_pinned_version(rig: LeaseLoadRig, load_type: str) -> None:
    rig.create_source([(1, "a"), (2, "b")])
    snapshot = rig.snapshot(load_type, "run-1")
    pinned = rig.latest_version(rig.source)
    # A commit after the pin (during PRE_LOAD) is not loaded by this run.
    rig.insert([(3, "c")])

    result = rig.load(load_type, "run-1", run_snapshot=snapshot)

    assert result.source_version == pinned
    assert rig.rows(rig.target, "id", "name") == [(1, "a"), (2, "b")]
    assert rig.properties(rig.target)["handuflow.sourceVersion"] == str(pinned)


@pytest.mark.parametrize("load_type", ["FULL_LOAD", "INCREMENTAL_CDC"])
def test_a_source_replaced_after_the_pin_is_refused(rig: LeaseLoadRig, load_type: str) -> None:
    rig.create_source([(1, "a"), (2, "b")])
    snapshot = rig.snapshot(load_type, "run-1")
    rig.spark.sql(f"DROP TABLE {rig.source}")
    rig.create_source([(9, "z")])

    with pytest.raises(DataFlowError) as caught:
        rig.load(load_type, "run-1", run_snapshot=snapshot)

    assert caught.value.code == LoadErrors.SOURCE_CHANGED_SINCE_CHECKS.code
    assert not rig.spark.catalog.tableExists(rig.target)
