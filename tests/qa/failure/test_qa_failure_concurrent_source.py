"""A source commit that lands while a load is running (after step 1 pinned V).

docs/load-types.md, "The standard load sequence":
  "1. Pin the source version. Read the source's latest Delta version V once; every read
   of the load uses V, so commits that land during the load are picked up by the next
   run."
The concurrent commit is injected inside step 5, just before the staging frame is first
evaluated, so any read that does not use V would pick it up.
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from hf_qa_failure_faults import (
    BUSINESS,
    FAILED_RUN,
    KEY,
    LOAD_TYPES,
    RETRY_RUN,
    SCHEMA,
    Rig,
    assert_multiset,
    counts,
    expected_scd2_history,
    scd2_epochs,
)
from hf_qa_helpers import (
    assert_same_rows,
    check_scd2_invariants,
    latest_version,
    snapshot,
    table_property,
    table_rows,
)
from pyspark.sql import DataFrame

from handuflow.data_flow_manager.load_strategy.base import LoadStrategy


def _late_commit(rig: Rig) -> None:
    if rig.load_type == "APPEND_LOAD":
        rig.world.insert(SCHEMA, [(30, "late", 300)])
    else:
        rig.world.sql(f"UPDATE {rig.src} SET name = 'late', qty = 555 WHERE id = 5")


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_commit_during_the_load_is_left_for_the_next_run(
    make_rig: Callable[..., Rig], load_type: str
) -> None:
    """Expected: the running load writes exactly the oracle at the pinned V (counts too,
    handuflow.sourceVersion = V) and the next run picks up V+1 without duplicates or loss.
    """

    rig = make_rig(load_type)
    rig.setup()
    version = rig.change()
    original = LoadStrategy._write_staging
    landed: list[int] = []

    def write_staging(self: LoadStrategy, frame: DataFrame) -> DataFrame:
        if not landed:
            _late_commit(rig)
            landed.append(latest_version(rig.spark, rig.src))
        return original(self, frame)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(LoadStrategy, "_write_staging", write_staging)
        result = rig.load(FAILED_RUN)
    assert landed == [version + 1], landed
    assert result.success and result.source_version == version, result
    assert counts(result) == rig.expected_counts(version), counts(result)
    assert table_property(rig.spark, rig.tgt, "handuflow.sourceVersion") == str(version)
    rig.assert_target_matches(version, "the load that ran during the late commit")
    at_v = snapshot(rig.spark, rig.src, version)

    late = version + 1
    following = rig.load(RETRY_RUN)
    assert following.success and following.source_version == late, following
    assert table_property(rig.spark, rig.tgt, "handuflow.sourceVersion") == str(late)
    rows = table_rows(rig.spark, rig.tgt)
    expected = snapshot(rig.spark, rig.src, late)
    if load_type == "SCD_TYPE_2":
        assert_same_rows(expected, [r for r in rows if r["__x_is_current"]], BUSINESS)
        assert not check_scd2_invariants(rows, KEY), check_scd2_invariants(rows, KEY)
        assert_multiset(
            expected_scd2_history([rig.initial_rows, at_v, expected]),
            scd2_epochs(rows),
            "SCD2 history after the next run",
        )
    else:
        assert_same_rows(expected, rows, BUSINESS, label="after the next run")
    late_key = 30 if load_type == "APPEND_LOAD" else 5
    late_rows = [r for r in rows if r["id"] == late_key and r.get("__x_is_current", True)]
    assert [r["__x_source_version"] for r in late_rows] == [late], late_rows
