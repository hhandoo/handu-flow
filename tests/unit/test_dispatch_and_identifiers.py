"""Regressions for QA defects C10, C53, C56 and NEW-failure-4 that need no Spark session.

- C10: identifier parts are back-quoted with inner backticks doubled, and one pair of
  surrounding backticks is removed (CONFIGURATION.md: identifiers are normalised).
- C53: a strategy that does not return a LoadResult is a failed feed (HF-DISPATCH-002).
- C56: two different targets never share a staging table name.
- NEW-failure-4: an unexpected error while checks run reaches the caller of
  Orchestrator.run as DataQualityError HF-DATA-QUALITY-013 with the error as cause.
"""

from __future__ import annotations

import itertools
import logging
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

import handuflow.data_flow_manager.load_dispatcher as load_dispatcher_module
import handuflow.orchestrator.orchestrator as orchestrator_module
from handuflow.data_flow_manager.dataclass.feed_meta import FeedMeta
from handuflow.data_flow_manager.dataclass.feed_specs import FeedSpecs
from handuflow.data_flow_manager.dataclass.load_manifest import LoadManifest
from handuflow.data_flow_manager.dataclass.load_result import LoadResult
from handuflow.data_flow_manager.exceptions import LoadExecutionError
from handuflow.data_flow_manager.load_dispatcher import LoadDispatcher
from handuflow.data_flow_manager.load_planner import LoadPlanner
from handuflow.dataclasses.address import Address
from handuflow.dataclasses.staging_layer import StagingLayerConfiguration
from handuflow.orchestrator import Orchestrator
from handuflow.platform.exceptions import DataQualityError, HanduflowError

# ----------------------------------------------------------------------------- C10


def test_identifier_parts_are_quoted_with_inner_backticks_doubled() -> None:
    address = Address("cat", ("a`b", "c"), "t` --x", "delta")
    assert address.table_identifier == "`cat`.`a``b`.`c`.`t`` --x`"
    assert address.namespace_identifier == "`cat`.`a``b`.`c`"


def test_one_pair_of_surrounding_backticks_is_removed_from_every_part() -> None:
    quoted = Address(" `cat` ", ("`raw`", "sales"), " `tgt` ", "delta")
    plain = Address("cat", ("raw", "sales"), "tgt", "delta")
    assert quoted == plain
    assert quoted.table_identifier == "`cat`.`raw`.`sales`.`tgt`"
    assert quoted.namespace_str == plain.namespace_str

    staging = StagingLayerConfiguration("`spark_catalog`", ("`stg`",), "p_", "_s", "delta")
    assert staging.staging_layer_namespace == "`spark_catalog`.`stg`"


def test_staging_prefix_and_suffix_cannot_end_the_quoted_identifier() -> None:
    staging = StagingLayerConfiguration(None, ("stg",), "victim` --", "`", "delta")
    identifier = staging.get_table_identifier("ns_0123", "t")
    assert identifier == "`stg`.`victim`` --ns_0123__t```"


# ----------------------------------------------------------------------------- C56


def _staging_name(address: Address) -> str:
    staging = StagingLayerConfiguration(None, ("stg",), "t_", "_s", "delta")
    return staging.get_table_identifier(address.namespace_str, address.name).lower()


def test_staging_token_never_contains_a_double_underscore_before_the_hash() -> None:
    for namespace in [("a__b",), ("_x_",), ("x", "_y"), ("___",), ("Sales-EU", "cur.2")]:
        token = Address(None, namespace, "t", "delta").namespace_str
        readable, digest = token.rsplit("_", 1)
        assert "__" not in token, token
        assert len(digest) == 16 and all(c in "0123456789abcdef" for c in digest), token
        assert not readable.endswith("_"), token


def test_different_targets_get_different_staging_names() -> None:
    """Names chosen so that the lossy readable part, case and ``__`` separators collide."""

    parts = ["sales", "Sales", "sales_", "sales__x", "x", "x__b", "b", "sales-eu", "sales_eu"]
    catalogs = [None, "spark_catalog", "other"]
    addresses = [
        Address(catalog, namespace, name, "delta")
        for catalog in catalogs
        for namespace in [*((p,) for p in parts), *itertools.permutations(parts[:4], 2)]
        for name in parts
    ]
    by_name: dict[str, Address] = {}
    for address in addresses:
        identity = (address.catalog, address.namespace, address.name)
        other = by_name.setdefault(_staging_name(address), address)
        assert (other.catalog, other.namespace, other.name) == identity, (other, address)


def test_crafted_separator_collision_of_the_old_name_formula_is_gone() -> None:
    """The QA reproduction: ``sales.x_<h2>__b`` and ``sales_<h1>__x.b`` used to collide."""

    first = Address(None, ("sales",), "b", "delta")
    readable, digest = first.namespace_str.rsplit("_", 1)
    namespace_b = f"{readable}_{digest}__x"
    second = Address(None, (namespace_b,), "b", "delta")
    _, digest_b = second.namespace_str.rsplit("_", 1)
    crafted = Address(None, ("sales",), f"x_{digest_b}__b", "delta")
    assert _staging_name(crafted) != _staging_name(second)


# ----------------------------------------------------------------------------- C53


def _manifest(feed_id: str, *depends_on: str) -> LoadManifest:
    return LoadManifest(
        feed_meta=FeedMeta(unique_identifier=feed_id, depends_on=list(depends_on)),
        source_address=Address(None, ("demo",), feed_id, "delta"),
        target_address=Address(None, ("test",), feed_id, "delta"),
        load_type="FULL_LOAD",
        feed_specs=FeedSpecs(primary_key="id"),
    )


class _Strategy:
    executed: list[str] = []

    def __init__(self, load_manifest: LoadManifest, configuration_context: Any) -> None:
        self.load_manifest = load_manifest

    def execute(self) -> Any:
        feed = self.load_manifest.feed_meta.unique_identifier
        _Strategy.executed.append(feed)
        if feed in ("A", "P1"):
            return None
        now = datetime.now()
        return LoadResult(success=True, load_type="FULL_LOAD", started_at=now, completed_at=now)


@pytest.mark.parametrize("parallel", [False, True])
def test_a_strategy_that_returns_no_load_result_fails_its_wave(
    monkeypatch: pytest.MonkeyPatch, parallel: bool
) -> None:
    monkeypatch.setattr(load_dispatcher_module, "STRATEGIES", {"FULL_LOAD": _Strategy})
    monkeypatch.setattr(_Strategy, "executed", [])
    context = SimpleNamespace(logging=SimpleNamespace(logger=logging.getLogger("HFUnitDispatch")))
    roots = [_manifest("P1"), _manifest("P2")] if parallel else [_manifest("A")]
    plan = LoadPlanner().build_plan([*roots, _manifest("B", roots[0].feed_meta.unique_identifier)])

    with pytest.raises(LoadExecutionError) as caught:
        LoadDispatcher(context).dispatch_plan(plan)  # type: ignore[arg-type]

    failed = roots[0].feed_meta.unique_identifier
    assert caught.value.code == "HF-DISPATCH-002"
    assert [result.unique_identifier for result in caught.value.failed_results] == [failed]
    assert isinstance(caught.value.__cause__, TypeError)
    assert "not a LoadResult" in str(caught.value.__cause__)
    assert "B" not in _Strategy.executed


# ----------------------------------------------------------------------- NEW-failure-4


def test_an_unexpected_error_while_checks_run_is_a_data_quality_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    boom = RuntimeError("executor lost (unit test)")

    class _Manager:
        def __init__(self, _context: Any) -> None:
            pass

        def run(self, _run_type: str) -> list[Any]:
            raise boom

    monkeypatch.setattr(orchestrator_module, "DataQualityManager", _Manager)
    context = SimpleNamespace(logging=SimpleNamespace(logger=logging.getLogger("HFUnitOrch")))
    enforce = Orchestrator._Orchestrator__enforce_data_quality  # type: ignore[attr-defined]

    with pytest.raises(DataQualityError) as caught:
        enforce(context, "POST_LOAD")

    assert caught.value.code == "HF-DATA-QUALITY-013"
    assert caught.value.__cause__ is boom and caught.value.cause is boom
    assert caught.value.context == {"run_type": "POST_LOAD"}


def test_a_handuflow_error_while_checks_run_is_re_raised_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    error = DataQualityError(orchestrator_module.DataQualityErrors.TABLE_NOT_FOUND)

    class _Manager:
        def __init__(self, _context: Any) -> None:
            pass

        def run(self, _run_type: str) -> list[Any]:
            raise error

    monkeypatch.setattr(orchestrator_module, "DataQualityManager", _Manager)
    context = SimpleNamespace(logging=SimpleNamespace(logger=logging.getLogger("HFUnitOrch")))
    enforce = Orchestrator._Orchestrator__enforce_data_quality  # type: ignore[attr-defined]

    with pytest.raises(HanduflowError) as caught:
        enforce(context, "PRE_LOAD")
    assert caught.value is error


def test_partition_columns_are_plain_names() -> None:
    names = ["`a-b`", " r ", "`x``y`", "`", "``", "`a`b`", "plain"]
    assert FeedSpecs(partition_columns=names).partition_columns == [
        "a-b", "r", "x`y", "`", "``", "`a`b`", "plain",
    ]  # fmt: skip
