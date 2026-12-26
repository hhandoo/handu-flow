"""The target was replaced by a parquet table (with or without handuflow properties).

Preconditions (docs/load-types.md, "Preconditions", checked "at load"; "Any failure
stops the load before anything is written"):
  - "An existing target without handuflow.loadType is not reused | APPEND_LOAD,
    INCREMENTAL_CDC, SCD_TYPE_2 | TARGET_NOT_MANAGED"; "FULL_LOAD still replaces an
    existing target that has no handuflow.loadType".
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from hf_qa_failure_faults import (
    BUSINESS,
    FAILED_RUN,
    LOAD_TYPES,
    RETRY_RUN,
    SCHEMA,
    Rig,
    chain_text,
    outcome,
)
from hf_qa_helpers import assert_same_rows, snapshot, table_rows

from handuflow import HanduflowError
from handuflow.platform.exceptions import DataFlowError, LoadErrors


@pytest.mark.parametrize("load_type", LOAD_TYPES)
def test_target_replaced_by_a_parquet_table(make_rig: Callable[..., Rig], load_type: str) -> None:
    """The target was dropped and recreated as a parquet table (no handuflow properties).

    Expected: the change-feed types refuse it with TARGET_NOT_MANAGED and leave its rows
    alone; FULL_LOAD replaces it (it has no handuflow.loadType) with a Delta table holding
    the snapshot at V.
    """

    rig = make_rig(load_type)
    rig.setup()
    rig.world.sql(f"DROP TABLE {rig.tgt}")
    rig.world.sql(f"CREATE TABLE {rig.tgt} ({SCHEMA}) USING parquet")
    rig.world.sql(f"INSERT INTO {rig.tgt} VALUES (99, 'parquet', 990)")
    version = rig.change()
    if load_type == "FULL_LOAD":
        result = rig.load(RETRY_RUN)
        assert result.success and result.load_mode == "INITIAL", result
        detail = rig.spark.sql(f"DESCRIBE DETAIL {rig.tgt}").first()
        assert detail["format"] == "delta"
        assert_same_rows(
            snapshot(rig.spark, rig.src, version), table_rows(rig.spark, rig.tgt), BUSINESS
        )
        return
    error = outcome(lambda: rig.load(FAILED_RUN))
    assert isinstance(error, DataFlowError), repr(error)
    assert error.code == LoadErrors.TARGET_NOT_MANAGED.code, chain_text(error)
    assert table_rows(rig.spark, rig.tgt) == [{"id": 99, "name": "parquet", "qty": 990}]


def test_parquet_target_carrying_handuflow_properties_is_not_reported_as_loaded(
    make_rig: Callable[..., Rig],
) -> None:
    """Regression for QA defect NEW-failure-3 (fixed): a parquet target with copied properties is "loaded".

    docs load-types.md, LoadResult: "target_version | The target's Delta version after the
    load and its maintenance". Invariant, not stated in docs: a load never reports success for a target that is not
    a Delta table, and a refusal comes before anything is written. (The table here was
    recreated as parquet with the properties copied over, for example by a migration
    script.) Asserted: the load fails with a HanduflowError before staging, or, if it
    succeeds, the target is a Delta table and target_version is its Delta version.
    """

    rig = make_rig("INCREMENTAL_CDC")
    rig.setup()
    props = {
        k: v
        for k, v in rig.spark.sql(f"SHOW TBLPROPERTIES {rig.tgt}").collect()
        if k.startswith("handuflow.")
    }
    rig.world.sql(f"DROP TABLE {rig.tgt}")
    assignments = ", ".join(f"'{k}'='{v}'" for k, v in props.items())
    rig.world.sql(f"CREATE TABLE {rig.tgt} ({SCHEMA}) USING parquet TBLPROPERTIES ({assignments})")
    result = outcome(lambda: rig.load(RETRY_RUN))
    if isinstance(result, Exception):
        assert isinstance(result, HanduflowError), chain_text(result)
        return
    detail = rig.spark.sql(f"DESCRIBE DETAIL {rig.tgt}").first()
    assert detail["format"] == "delta" and result.target_version is not None, (
        f"load reported success ({result.load_mode}, target_version={result.target_version}) "
        f"for a {detail['format']} target"
    )
    assert result.target_version >= 0, result
