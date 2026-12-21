"""Stage 7: what a full load promises to the rest of the run.

It returns a LoadResult, keeps each feed's staging table separate, creates the
target namespace in the target's catalog, and reports failures as handu-flow errors.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from hf_full_load_helpers import Rig

from handuflow.data_flow_manager.dataclass.load_result import LoadResult
from handuflow.data_flow_manager.load_strategy.full_load import FullLoadStrategy
from handuflow.dataclasses.address import Address
from handuflow.dataclasses.staging_layer import StagingLayerConfiguration
from handuflow.platform.exceptions import HanduflowError

ROWS = [(1, "ann"), (2, "bob"), (3, "cy")]


def test_execute_returns_a_load_result(rig: Rig) -> None:
    """
    LoadStrategy.execute is declared to return a LoadResult; the dispatcher needs
    it to know what happened.
    """
    rig.write_source(ROWS)

    result = rig.load()

    assert isinstance(result, LoadResult), f"execute() returned {result!r}"
    assert result.success and result.load_type == "FULL_LOAD"
    assert result.records_written == len(ROWS)
    assert result.started_at <= result.completed_at


def test_missing_source_is_a_handuflow_error(rig: Rig) -> None:
    """
    A source table that does not exist is reported as a handu-flow error.
    """
    with pytest.raises(Exception) as exc_info:
        rig.load()

    assert isinstance(exc_info.value, HanduflowError), (
        f"got {type(exc_info.value).__name__}: {str(exc_info.value)[:120]}"
    )


@pytest.mark.parametrize(
    ("first", "second"),
    [
        pytest.param(("sales_eu",), ("saleseu",), id="underscore_dropped"),
        pytest.param(("cur", "eu"), ("cureu",), id="parts_joined"),
        pytest.param(("cur-eu",), ("cur_eu",), id="punctuation_dropped"),
    ],
)
def test_different_targets_get_different_staging_tables(
    first: tuple[str, ...],
    second: tuple[str, ...],
) -> None:
    """
    Two feeds writing different targets must never share a staging table: in
    one parallel wave they would overwrite each other's staged rows.
    """
    staging = StagingLayerConfiguration(None, ("stg",), "t_", "_s", "delta")

    def staging_for(namespace: tuple[str, ...]) -> str:
        target = Address(None, namespace, "orders", "delta")
        return staging.get_table_identifier(target.namespace_str, target.name)

    assert staging_for(first) != staging_for(second)


def test_target_namespace_is_created_in_the_target_catalog() -> None:
    """
    For a target `lake`.`cur`.`orders`, the namespace created must be `lake`.`cur`,
    not `cur` in whatever catalog is current.
    """
    statements: list[str] = []
    target = Address("lake", ("cur",), "orders", "delta")
    fake_self = SimpleNamespace(
        load_manifest=SimpleNamespace(target_address=target),
        spark_session=SimpleNamespace(sql=lambda sql, *a, **k: statements.append(sql)),
    )

    FullLoadStrategy._target_prep(fake_self)

    assert len(statements) == 1
    assert "`lake`.`cur`" in statements[0], statements[0]
