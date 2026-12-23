"""Tampered handuflow.sourceVersion on an existing target (removed, not an integer).

Preconditions (docs/load-types.md, "Preconditions", checked "at load"; "Any failure
stops the load before anything is written"):
  - "An existing target without handuflow.loadType is not reused | APPEND_LOAD,
    INCREMENTAL_CDC, SCD_TYPE_2 | TARGET_NOT_MANAGED" (ERROR_CODES.md HF-LOAD-014: "...
    handuflow.loadType or handuflow.sourceVersion is missing"); recovery: drop the target.
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from hf_qa_failure_checks import assert_refused, recover_by_dropping_the_target
from hf_qa_failure_faults import (
    BUSINESS,
    LOAD_TYPES,
    RETRY_RUN,
    Rig,
)
from hf_qa_helpers import assert_same_rows, snapshot

from handuflow.platform.exceptions import LoadErrors


@pytest.mark.parametrize("tamper", ["unset", "not_an_integer"])
@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_source_version_property_removed_or_garbled(
    make_rig: Callable[..., Rig], load_type: str, tamper: str
) -> None:
    """handuflow.sourceVersion removed, or set to a non-integer, on an existing target.

    Expected: the change-feed types refuse the target with TARGET_NOT_MANAGED (HF-LOAD-014)
    before anything is written (re-applying the change feed without a trusted L could
    duplicate or lose rows); the documented recovery (drop the target) then works.
    FULL_LOAD has nothing to lose by reloading: it reloads the snapshot at V.
    """

    rig = make_rig(load_type)
    rig.setup()
    if tamper == "unset":
        rig.world.sql(f"ALTER TABLE {rig.tgt} UNSET TBLPROPERTIES ('handuflow.sourceVersion')")
    else:
        rig.world.sql(f"ALTER TABLE {rig.tgt} SET TBLPROPERTIES ('handuflow.sourceVersion'='x7')")
    version = rig.change()
    if load_type == "FULL_LOAD":
        result = rig.load(RETRY_RUN)
        assert result.success and result.source_version == version, result
        assert_same_rows(snapshot(rig.spark, rig.src, version), rig.state().rows, BUSINESS)
        assert rig.state().source_version == str(version)
        return
    error = assert_refused(rig, LoadErrors.TARGET_NOT_MANAGED.code)
    assert "handuflow.sourceVersion" in str(error.context.get("reason")), error.context
    recover_by_dropping_the_target(rig, version)
