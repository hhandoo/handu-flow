"""Unit tests for the C18 run snapshot model and the resolver's pure decisions."""

from __future__ import annotations

import dataclasses
from types import MappingProxyType

import pytest

from handuflow.data_flow_manager.dataclass.feed_meta import FeedMeta
from handuflow.data_flow_manager.dataclass.feed_specs import FeedSpecs
from handuflow.data_flow_manager.dataclass.load_manifest import LoadManifest
from handuflow.data_flow_manager.run_snapshot import (
    ProgressAhead,
    SessionCatalogs,
    address_identity,
    classify_progress_ahead,
    dependency_closure,
    superseded_error,
)
from handuflow.dataclasses.address import Address
from handuflow.dataclasses.run_snapshot import (
    FeedSource,
    PinnedTable,
    RunSnapshot,
    SourceKind,
    UnpinnedReason,
)
from handuflow.platform.configurator.dataclasses.context import ConfigurationContext
from handuflow.platform.exceptions import DataFlowError, LoadErrors, PlanningErrors
from handuflow.platform.exceptions.errors.data_quality import DataQualityErrors

SRC = ("spark_catalog", ("raw",), "orders")
MID = ("spark_catalog", ("cur",), "orders")
VIEW = ("spark_catalog", ("raw",), "orders_v")


def _pin(identity=SRC, version: int | None = 3, table_id: str | None = "id-1") -> PinnedTable:
    if version is None:
        return PinnedTable(identity, "x", None, unpinned_reason=UnpinnedReason.VIEW)
    return PinnedTable(identity, "x", version, table_id)


def _snapshot() -> RunSnapshot:
    return RunSnapshot(
        run_id="r1",
        tables={SRC: _pin(SRC, 3), MID: _pin(MID, 7, "id-2"), VIEW: _pin(VIEW, None)},
        feeds={
            "a": FeedSource("a", SRC, SourceKind.PINNED),
            "a2": FeedSource("a2", SRC, SourceKind.PINNED),
            "b": FeedSource("b", MID, SourceKind.CHAINED, upstream_feed="a"),
            "v": FeedSource("v", VIEW, SourceKind.UNPINNED),
        },
    )


# ----------------------------------------------------------------------- model


def test_pinned_table_needs_a_version_or_a_reason() -> None:
    with pytest.raises(ValueError):
        PinnedTable(SRC, "x", None)
    with pytest.raises(ValueError):
        PinnedTable(SRC, "x", 1, unpinned_reason=UnpinnedReason.VIEW)
    with pytest.raises(ValueError):
        PinnedTable(SRC, "x", -1)
    assert PinnedTable(SRC, "x", 0).is_pinned


def test_pinned_table_is_frozen() -> None:
    pin = _pin()
    with pytest.raises(dataclasses.FrozenInstanceError):
        pin.version = 9  # type: ignore[misc]


def test_feed_source_chained_needs_upstream() -> None:
    with pytest.raises(ValueError):
        FeedSource("b", MID, SourceKind.CHAINED)
    with pytest.raises(ValueError):
        FeedSource("b", MID, SourceKind.PINNED, upstream_feed="a")


def test_snapshot_mappings_are_read_only_copies() -> None:
    tables = {SRC: _pin()}
    snapshot = RunSnapshot(
        "r1", tables=tables, feeds={"a": FeedSource("a", SRC, SourceKind.PINNED)}
    )
    tables[MID] = _pin(MID)
    assert MID not in snapshot.tables
    assert isinstance(snapshot.tables, MappingProxyType)
    with pytest.raises(TypeError):
        snapshot.tables[MID] = _pin(MID)  # type: ignore[index]


def test_snapshot_rejects_inconsistent_entries() -> None:
    with pytest.raises(ValueError, match="no pin"):
        RunSnapshot("r", feeds={"a": FeedSource("a", SRC, SourceKind.PINNED)})
    with pytest.raises(ValueError, match="keyed"):
        RunSnapshot("r", tables={MID: _pin(SRC)})
    with pytest.raises(ValueError, match="UNPINNED"):
        RunSnapshot(
            "r", tables={SRC: _pin(SRC, None)}, feeds={"a": FeedSource("a", SRC, SourceKind.PINNED)}
        )


def test_source_and_check_pins_per_kind() -> None:
    snapshot = _snapshot()
    # Shared source: one pin object for both feeds.
    assert snapshot.source("a") is snapshot.source("a2") is snapshot.tables[SRC]
    assert snapshot.check_pin("a") is snapshot.tables[SRC]
    # Chained: the load pins its own version; the checks read the pre-run pin.
    assert snapshot.source("b") is None
    check_pin = snapshot.check_pin("b")
    assert check_pin is not None and check_pin.version == 7
    # Unpinned: the pin says why, and has no version.
    view = snapshot.source("v")
    assert view is not None and view.version is None
    assert view.unpinned_reason is UnpinnedReason.VIEW
    # Not in the snapshot: today's behaviour.
    assert snapshot.source("zzz") is None and snapshot.check_pin("zzz") is None
    assert snapshot.feed("zzz") is None


def test_with_targets_returns_a_new_snapshot() -> None:
    snapshot = _snapshot()
    updated = snapshot.with_targets({MID: 12, SRC: None})
    assert snapshot.target_version(MID) is None
    assert updated.target_version(MID) == 12
    assert updated.target_version(SRC) is None
    assert updated.with_targets({MID: None}).target_version(MID) is None
    assert updated.tables == snapshot.tables
    with pytest.raises(ValueError):
        snapshot.with_targets({MID: -1})


def test_repinned_replaces_only_named_tables_and_updates_kinds() -> None:
    snapshot = _snapshot()
    moved = snapshot.repinned([_pin(SRC, 5, "id-1")])
    assert moved.tables[SRC].version == 5
    assert moved.tables[MID] is snapshot.tables[MID]
    assert snapshot.tables[SRC].version == 3
    # A source that became unpinnable turns its feeds UNPINNED; chained feeds stay chained.
    gone = snapshot.repinned(
        [PinnedTable(SRC, "x", None, unpinned_reason=UnpinnedReason.MISSING)]
    ).repinned([PinnedTable(MID, "x", None, unpinned_reason=UnpinnedReason.MISSING)])
    assert gone.feeds["a"].kind is SourceKind.UNPINNED
    assert gone.feeds["b"].kind is SourceKind.CHAINED
    with pytest.raises(ValueError, match="not a source"):
        snapshot.repinned([_pin(("c", ("n",), "t"))])


def test_context_run_snapshot_defaults_to_none_and_replace_sets_it() -> None:
    (field,) = [f for f in dataclasses.fields(ConfigurationContext) if f.name == "run_snapshot"]
    assert field.default is None

    # dataclasses.replace works on the frozen slots context (no real services needed).
    values = {
        f.name: object()
        for f in dataclasses.fields(ConfigurationContext)
        if f.default is dataclasses.MISSING and f.default_factory is dataclasses.MISSING
    }
    context = ConfigurationContext(**values)  # type: ignore[arg-type]
    assert context.run_snapshot is None
    pinned = dataclasses.replace(context, run_snapshot=_snapshot())
    assert pinned.run_snapshot is not None and pinned.run_snapshot.run_id == "r1"
    assert context.run_snapshot is None
    assert pinned.run_id is context.run_id


# -------------------------------------------------------------------- resolver


def _manifest(feed_id: str, depends_on: list[str] | None = None) -> LoadManifest:
    address = Address(None, ("raw",), feed_id, "delta")
    return LoadManifest(
        feed_meta=FeedMeta(unique_identifier=feed_id, depends_on=depends_on or []),
        source_address=address,
        target_address=address,
        load_type="FULL_LOAD",
        feed_specs=FeedSpecs(),
    )


def test_dependency_closure_is_transitive_and_tolerates_cycles_and_unknown_ids() -> None:
    manifests = [
        _manifest("a"),
        _manifest("b", ["a"]),
        _manifest("c", ["b", "unknown"]),
        _manifest("x", ["y"]),
        _manifest("y", ["x"]),
    ]
    closure = dependency_closure(manifests)
    assert closure["a"] == frozenset()
    assert closure["b"] == {"a"}
    assert closure["c"] == {"a", "b"}
    assert closure["x"] == {"y"}
    assert closure["y"] == {"x"}


def test_dependency_closure_rejects_duplicate_ids() -> None:
    with pytest.raises(DataFlowError) as raised:
        dependency_closure([_manifest("a"), _manifest("a")])
    assert raised.value.error is PlanningErrors.DUPLICATE_UNIQUE_IDENTIFIER


def test_address_identity_normalises_like_validation() -> None:
    catalogs = SessionCatalogs(current="spark_catalog", known=frozenset({"spark_catalog", "uc"}))
    plain = Address(None, ("Raw",), "`Orders`", "delta")
    explicit = Address("SPARK_CATALOG", ("raw",), "orders", "delta")
    in_namespace = Address(None, ("spark_catalog", "raw"), "orders", "delta")
    assert (
        address_identity(plain, catalogs)
        == address_identity(explicit, catalogs)
        == address_identity(in_namespace, catalogs)
        == SRC
    )
    assert address_identity(Address(None, ("uc", "raw"), "orders", "delta"), catalogs)[0] == "uc"
    with pytest.raises(ValueError):
        address_identity(Address(None, ("raw",), "ord`ers", "delta"), catalogs)


# -------------------------------------------------------------- superseded rule


@pytest.mark.parametrize(
    ("from_snapshot", "same_id", "latest", "expected"),
    [
        (True, True, 9, ProgressAhead.SUPERSEDED),
        (True, True, 8, ProgressAhead.SUPERSEDED),
        (True, True, 7, ProgressAhead.REGRESSED),  # latest < L: the source went back
        (True, False, 9, ProgressAhead.REGRESSED),  # another table id
        (False, True, 9, ProgressAhead.REGRESSED),  # not a snapshot pin
        (True, True, None, ProgressAhead.REGRESSED),
    ],
)
def test_classify_progress_ahead(
    from_snapshot: bool, same_id: bool, latest: int | None, expected: ProgressAhead
) -> None:
    assert (
        classify_progress_ahead(
            pinned_version=5,
            recorded_version=8,
            pinned_from_snapshot=from_snapshot,
            source_table_id_unchanged=same_id,
            latest_version=latest,
        )
        is expected
    )


def test_classify_progress_ahead_needs_progress_ahead() -> None:
    with pytest.raises(ValueError):
        classify_progress_ahead(
            pinned_version=5,
            recorded_version=5,
            pinned_from_snapshot=True,
            source_table_id_unchanged=True,
            latest_version=9,
        )


def test_superseded_error_is_a_recoverable_concurrent_load() -> None:
    error = superseded_error(feed_id="a", target="t", pinned_version=5, recorded_version=8)
    assert error.error is LoadErrors.CONCURRENT_LOAD
    assert error.recoverable
    assert "newer than this run's snapshot version 5" in error.context["reason"]


def test_new_error_codes() -> None:
    assert LoadErrors.SOURCE_CHANGED_SINCE_CHECKS.code == "HF-LOAD-026"
    assert LoadErrors.SOURCE_CHANGED_SINCE_CHECKS.recoverable
    assert DataQualityErrors.SOURCE_CHANGED_DURING_CHECK.code == "HF-DATA-QUALITY-017"
    assert DataQualityErrors.SOURCE_CHANGED_DURING_CHECK.recoverable


# ------------------------------------------------------------ missing sources


def test_not_found_conditions_match_data_quality() -> None:
    from handuflow.data_flow_manager import run_snapshot
    from handuflow.data_quality import base

    assert run_snapshot._NOT_FOUND_CONDITIONS == base._TABLE_NOT_FOUND_CONDITIONS


@pytest.mark.parametrize(
    ("identifier", "namespace"),
    [
        ("`c`.`db`.`t`", "`c`.`db`"),
        ("`c`.`a`.`b`.`t`", "`c`.`a`.`b`"),
        ("`db`.`t`", "`db`"),
        ("`t`", ""),
        ("db.t", ""),
        ("`c`.db.`t`", ""),
    ],
)
def test_namespace_of(identifier: str, namespace: str) -> None:
    from handuflow.data_flow_manager.run_snapshot import _namespace_of

    assert _namespace_of(identifier) == namespace


class _Catalog:
    def __init__(self, table: object, database: object) -> None:
        self._table, self._database = table, database
        self.asked: list[str] = []

    @staticmethod
    def _answer(answer: object) -> bool:
        if isinstance(answer, BaseException):
            raise answer
        return bool(answer)

    def tableExists(self, name: str) -> bool:  # noqa: N802 - the Spark API name
        self.asked.append(f"table {name}")
        return self._answer(self._table)

    def databaseExists(self, name: str) -> bool:  # noqa: N802 - the Spark API name
        self.asked.append(f"database {name}")
        return self._answer(self._database)


class _Spark:
    def __init__(self, catalog: _Catalog) -> None:
        self.catalog = catalog


@pytest.mark.parametrize(
    ("table", "database", "missing"),
    [
        (False, True, True),  # the catalog says the table does not exist
        (True, True, False),  # it exists: the DESCRIBE failure is real
        (RuntimeError("no answer"), False, True),  # the namespace does not exist
        (RuntimeError("no answer"), True, False),
        (RuntimeError("no answer"), RuntimeError("no answer"), False),  # not known
    ],
)
def test_is_missing_decides_like_data_quality(
    table: object, database: object, missing: bool
) -> None:
    from handuflow.data_flow_manager.run_snapshot import _is_missing

    catalog = _Catalog(table, database)
    assert _is_missing(_Spark(catalog), "`c`.`db`.`t`", RuntimeError("describe")) is missing  # type: ignore[arg-type]
    if isinstance(table, BaseException):
        assert catalog.asked == ["table `c`.`db`.`t`", "database `c`.`db`"]
