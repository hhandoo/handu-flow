"""The row checks of a run read a table once, and report what separate scans would."""

from __future__ import annotations

from typing import Any

import pytest
from hf_qa_dq_support import DQProject, check, group
from hf_qa_helpers import World, feed_yaml

from handuflow.data_quality.base import BaseDataQualityCheck
from handuflow.data_quality.manager import DataQualityManager
from handuflow.data_quality.shared_counts import SharedCounts

SCHEMA = "Id INT, name STRING, amount INT"
ROWS = [(1, "a", 1), (2, " ", 5), (3, None, 50), (3, "c", None)]
RANGE = {"range": {"from_inc": 0, "to_exc": 10}}
GROUPS = [
    group("names", "NAME", [check("null_check"), check("not_blank_check", threshold=0.5)]),
    group("amounts", "amount", [check("range_check", **RANGE), check("null_check")]),
    group("ids", "id", [check("duplicate_check"), check("null_check")]),
]


def _feed(world: World, groups: list[dict[str, Any]]) -> dict[str, Any]:
    return feed_yaml(
        "shared", "FULL_LOAD", (world.source_db, "src"), (world.target_db, "tgt"), checks=groups
    )


@pytest.fixture
def scans(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    seen: dict[str, Any] = {"own": [], "runs": [], "shared": []}
    count, run = BaseDataQualityCheck._count_rows, DataQualityManager.run
    scan = SharedCounts._scan

    def shared(self: SharedCounts, *args: Any, **kwargs: Any) -> Any:
        seen["shared"].append(args)
        return scan(self, *args, **kwargs)

    def counted(dataframe: Any, failed: Any) -> tuple[int, int]:
        seen["own"].append(str(failed))
        return count(dataframe, failed)

    def kept(self: DataQualityManager, run_type: str = "PRE_LOAD") -> Any:
        try:
            return run(self, run_type)
        finally:
            seen["runs"].append((run_type, list(self.finished.values()), self.stopped_at))

    monkeypatch.setattr(BaseDataQualityCheck, "_count_rows", staticmethod(counted))
    monkeypatch.setattr(DataQualityManager, "run", kept)
    monkeypatch.setattr(SharedCounts, "_scan", shared)
    return seen


def _outcome(run: Any) -> list[tuple[Any, ...]]:
    return [
        (r.check_group_identifier, r.check_name, r.column, r.total_rows, r.failed_rows, r.is_passed)
        for r in run[1]
    ]


def test_the_checks_of_a_table_share_one_scan(
    world: World, project: DQProject, scans: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Five scans of the table before; also: the letter case of a column does not matter."""

    world.create_source(SCHEMA, ROWS)
    project.add_feed("f.yml", _feed(world, GROUPS))
    project.run(world.spark)
    assert scans["own"] == []
    assert len(scans["shared"]) == 1
    expected = [
        ("names", "null_check", "NAME", 4, 1, False),
        ("names", "not_blank_check", "NAME", 4, 1, True),
        ("amounts", "range_check", "amount", 4, 1, False),
        ("amounts", "null_check", "amount", 4, 1, False),
        ("ids", "duplicate_check", "id", 4, 2, False),
        ("ids", "null_check", "id", 4, 0, True),
    ]
    assert _outcome(scans["runs"][0]) == expected

    monkeypatch.setattr(SharedCounts, "counts", lambda *_: None)
    project.run(world.spark)
    assert len(scans["own"]) == 5
    assert _outcome(scans["runs"][-1]) == expected


@pytest.mark.parametrize("bad", ["no_such_column", "amount"])
def test_a_check_that_cannot_run_is_reported_at_its_own_turn(
    world: World, project: DQProject, scans: dict[str, Any], bad: str
) -> None:
    """A wrong column, or bounds of two types: only that check fails, after the ones before."""

    world.create_source(SCHEMA, ROWS)
    options = {"range": {"from_inc": 0, "to_exc": "x"}} if bad == "amount" else RANGE
    groups = [
        group("first", "name", [check("null_check"), check("not_blank_check")]),
        group("bad", bad, [check("range_check", **options)]),
        group("after", "id", [check("null_check")]),
    ]
    project.add_feed("f.yml", _feed(world, groups))
    try:
        # Validation refuses bounds of two types already; the checks must cope by themselves.
        project.run_checks(world.spark, validate=False)
    except Exception:  # noqa: BLE001 - how it is reported is not the subject here
        pass
    _, finished, stopped_at = scans["runs"][0]
    assert [r.check_group_identifier for r in finished] == ["first", "first"]
    assert stopped_at == ("shared", "bad", "range_check")


def test_a_value_one_check_cannot_read_does_not_disturb_the_others(
    world: World, project: DQProject, scans: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A scan that fails for one condition: every check scans by itself, as before."""

    from pyspark.sql import functions as F

    from handuflow.data_quality.checks import RangeCheck

    world.create_source(SCHEMA, ROWS)
    monkeypatch.setattr(
        RangeCheck,
        "failed_rows",
        lambda self, _: F.raise_error(F.lit("cannot be read")).cast("boolean"),
    )
    groups = [
        group("names", "name", [check("null_check")]),
        group("amounts", "amount", [check("range_check", **RANGE)]),
    ]
    project.add_feed("f.yml", _feed(world, groups))
    try:
        project.run(world.spark)
    except Exception:  # noqa: BLE001 - see above
        pass
    _, finished, stopped_at = scans["runs"][0]
    assert [(r.check_name, r.total_rows, r.failed_rows) for r in finished] == [("null_check", 4, 1)]
    assert stopped_at == ("shared", "amounts", "range_check")


def test_a_run_without_a_pinned_version_does_not_share(
    world: World, project: DQProject, scans: dict[str, Any]
) -> None:
    """The latest data may change between two checks: each reads for itself, as before."""

    world.create_source(SCHEMA, ROWS)
    world.sql(f"CREATE VIEW {world.src('seen')} AS SELECT * FROM {world.src()}")
    feed = _feed(world, GROUPS[:1])
    feed["source"]["table_name" if "table_name" in feed["source"] else "name"] = "seen"
    project.add_feed("f.yml", feed)
    project.run(world.spark)
    assert len(scans["own"]) == 2
