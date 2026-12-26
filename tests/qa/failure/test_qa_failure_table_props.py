"""Tampered target properties: sourceVersion ahead of the source, loadType changed/removed.

Preconditions (docs/load-types.md, "Preconditions", checked "at load"; "Any failure
stops the load before anything is written"):
  - step 4: "L > V: ... The load fails with SOURCE_VERSION_REGRESSED. To recover, drop the
    target and run again (initial load)."
  - "An existing target was loaded by the same load type (handuflow.loadType) | all |
    LOAD_TYPE_MISMATCH"; "An existing target without handuflow.loadType is not reused |
    APPEND_LOAD, INCREMENTAL_CDC, SCD_TYPE_2 | TARGET_NOT_MANAGED"; "FULL_LOAD still
    replaces an existing target that has no handuflow.loadType ... It refuses a target
    that another load type manages."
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

OTHER_TYPE = {
    "FULL_LOAD": "INCREMENTAL_CDC",
    "APPEND_LOAD": "SCD_TYPE_2",
    "INCREMENTAL_CDC": "SCD_TYPE_2",
    "SCD_TYPE_2": "INCREMENTAL_CDC",
}


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_source_version_property_ahead_of_the_source(
    make_rig: Callable[..., Rig], load_type: str
) -> None:
    """handuflow.sourceVersion larger than the source's latest version (L > V).

    Expected (step 4): SOURCE_VERSION_REGRESSED (HF-LOAD-010), nothing written, and the
    documented recovery (drop the target, re-run) gives the snapshot at V.
    """

    rig = make_rig(load_type)
    rig.setup()
    version = rig.change()
    rig.world.sql(
        f"ALTER TABLE {rig.tgt} SET TBLPROPERTIES ('handuflow.sourceVersion'='{version + 5}')"
    )
    error = assert_refused(rig, LoadErrors.SOURCE_VERSION_REGRESSED.code)
    assert error.context.get("source_version") == version, error.context
    recover_by_dropping_the_target(rig, version)


@pytest.mark.parametrize("tamper", ["other_type", "unset"])
@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_load_type_property_changed_or_removed(
    make_rig: Callable[..., Rig], load_type: str, tamper: str
) -> None:
    """handuflow.loadType changed to another load type, or removed.

    Expected: another type -> LOAD_TYPE_MISMATCH (HF-LOAD-013) for every load type,
    nothing written. Removed -> TARGET_NOT_MANAGED for the change-feed types; FULL_LOAD
    "still replaces an existing target that has no handuflow.loadType".
    """

    rig = make_rig(load_type)
    rig.setup()
    if tamper == "other_type":
        rig.world.sql(
            f"ALTER TABLE {rig.tgt} SET TBLPROPERTIES "
            f"('handuflow.loadType'='{OTHER_TYPE[load_type]}')"
        )
    else:
        rig.world.sql(f"ALTER TABLE {rig.tgt} UNSET TBLPROPERTIES ('handuflow.loadType')")
    version = rig.change()
    if tamper == "other_type":
        error = assert_refused(rig, LoadErrors.LOAD_TYPE_MISMATCH.code)
        assert error.context.get("target_load_type") == OTHER_TYPE[load_type], error.context
        return
    if load_type == "FULL_LOAD":
        result = rig.load(RETRY_RUN)
        assert result.success, result
        assert_same_rows(snapshot(rig.spark, rig.src, version), rig.state().rows, BUSINESS)
        assert rig.state().load_type == "FULL_LOAD"
        return
    assert_refused(rig, LoadErrors.TARGET_NOT_MANAGED.code)
