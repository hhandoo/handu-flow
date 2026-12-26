"""The parts of the system restore that need no Spark."""

from __future__ import annotations

import time
from types import SimpleNamespace
from typing import Any

import pytest

from handuflow import ConfigurationError, DataFlowError, RestoreError, RestoreErrors
from handuflow.data_flow_manager.housekeeping import commits_between, versions_with_same_rows
from handuflow.data_flow_manager.lease import mirror_user_metadata
from handuflow.platform.configurator.dataclasses.restore import parse_restore_section
from handuflow.restore import manager
from handuflow.restore.models import RECORD_ONLY, UNFINISHED, RestoreEvent
from handuflow.restore.table_state import TableState, reason_of


@pytest.mark.parametrize(
    ("section", "enabled"),
    [
        (None, True),
        ({}, True),
        ({"enabled": "true"}, True),
        ({"Enabled": " NO "}, False),
        ({"enabled": "0"}, False),
        ({"enabled": "on", "system_name": "demo"}, True),
    ],
)
def test_the_restore_section(section: dict[str, str] | None, enabled: bool) -> None:
    assert parse_restore_section(section, ignored_keys=["system_name"]).enabled is enabled


@pytest.mark.parametrize(
    ("section", "key"),
    [
        ({"enabled": ""}, "enabled"),
        ({"enabled": "maybe"}, "enabled"),
        ({"enable": "true"}, "enable"),
    ],
)
def test_a_wrong_restore_section(section: dict[str, str], key: str) -> None:
    with pytest.raises(ConfigurationError) as caught:
        parse_restore_section(section)
    assert caught.value.code == "HF-CONFIGURATION-009" and caught.value.context["key"] == key


def test_the_errors_keep_their_place_in_the_hierarchy() -> None:
    error = RestoreError(RestoreErrors.NOT_RESTORABLE, problems=["x"])
    assert isinstance(error, DataFlowError) and error.code == "HF-RESTORE-003"


def test_no_event_is_both_a_record_and_unfinished() -> None:
    assert not UNFINISHED & RECORD_ONLY


def _state(**changes: Any) -> TableState:
    values: dict[str, Any] = {
        "version": 3,
        "committed_at": 1_700_000_000_123_456,
        "commit": "c",
        "table_id": "t",
        "schema": '{"type":"struct","fields":[]}',
        "partition_columns": ["ä b"],
        "files": 2,
        "bytes": 10,
        "properties": {"handuflow.sourceVersion": "7"},
    }
    return TableState(**(values | changes))


def test_a_state_survives_its_text() -> None:
    assert TableState.from_json(_state().to_json()) == _state()


def test_what_makes_two_states_different() -> None:
    assert (
        _state().differences(_state(version=9, committed_at=1, commit="d", files=3, bytes=11)) == []
    )
    assert _state().differences(_state(files=3), files=True) == ["files"]
    changed = _state(table_id="u", schema="x", partition_columns=[], properties={})
    assert _state().differences(changed) == [
        "table_id",
        "schema",
        "partition_columns",
        "properties",
    ]


def _commit(operation: str, metadata: str | None = None, **parameters: Any) -> Any:
    return {
        "operation": operation,
        "userMetadata": metadata,
        "operationParameters": parameters,
        "operationMetrics": {},
    }


def test_versions_with_the_same_rows() -> None:
    """Back over lease commits, and through a RESTORE, but never over a write."""

    lease = mirror_user_metadata("run", 1)
    commits = {
        1: _commit("WRITE"),
        2: _commit("SET TBLPROPERTIES"),
        3: _commit("WRITE"),
        4: _commit("RESTORE", lease, version="2", timestamp=None),
        5: _commit("MERGE"),
    }
    assert 3 not in versions_with_same_rows(commits, 4)
    assert {4, 2} <= versions_with_same_rows(commits, 4)
    assert versions_with_same_rows(commits, 5) == {5}
    assert versions_with_same_rows(commits, 3) == {3}
    # A RESTORE by timestamp names no version, and a version out of the history ends the search.
    assert versions_with_same_rows({4: _commit("RESTORE", timestamp="2026")}, 4) == {4}
    assert versions_with_same_rows({}, 4) == {4}


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        ("no space\nmore", "ValueError: no space"),
        ("", "ValueError: "),
        ("An error occurred while calling o1.count.\n: a.b.C: gone\n\tat x", "a.b.C: gone"),
        ("An error occurred while calling o1.x.\n: a.B: 1\nCaused by: a.C: 2\n\tat y", "a.C: 2"),
    ],
)
def test_one_line_says_why(text: str, reason: str) -> None:
    assert reason_of(ValueError(text)) == reason


def test_every_item_gets_its_result_or_its_error() -> None:
    def work(item: int) -> int:
        if item == 2:
            raise ValueError("two")
        return item * 10

    first, second, third = manager._each([1, 2, 3], work)
    assert (first, third) == (10, 30) and isinstance(second, ValueError)
    assert manager._each([], work) == []
    with pytest.raises(ValueError, match="two"):
        manager._all([first, second, third])


def test_the_user_is_named_without_a_user_name(monkeypatch: pytest.MonkeyPatch) -> None:
    """getpass finds none, for example, in a container that runs with an unknown user id."""

    def unknown() -> str:
        raise OSError("no username set")

    monkeypatch.setattr(manager, "getpass", SimpleNamespace(getuser=unknown))
    assert manager._user().startswith("unknown@")


@pytest.mark.parametrize("parallel", [1, 2])
def test_an_interrupt_leaves_the_waiting_items_alone(
    monkeypatch: pytest.MonkeyPatch, parallel: int
) -> None:
    monkeypatch.setattr(manager, "_PARALLEL", parallel)
    ran: list[int] = []

    def work(item: int) -> None:
        ran.append(item)
        if item == 0:
            raise KeyboardInterrupt
        time.sleep(0.05)

    with pytest.raises(KeyboardInterrupt):
        manager._each(list(range(20)), work)
    assert len(ran) <= parallel


@pytest.mark.parametrize(
    ("events", "in_force"),
    [
        ("", None),
        ("a:STARTED", "a:STARTED"),
        ("a:STARTED a:COMPLETED", "a:COMPLETED"),
        ("a:STARTED a:COMPLETED a:HOLD_RELEASED", None),
        ("a:STARTED a:ROLLED_BACK", None),
        ("a:STARTED a:INCOMPLETE x:REFUSED y:NO_OP", "a:INCOMPLETE"),
        ("a:STARTED a:COMPLETED u:UNDO_STARTED", "u:UNDO_STARTED"),
        ("a:STARTED a:COMPLETED u:UNDO_STARTED u:UNDONE", None),
        # a second restore on top of the first
        ("a:STARTED a:COMPLETED b:STARTED b:COMPLETED", "b:COMPLETED"),
        ("a:STARTED a:COMPLETED b:STARTED b:ROLLED_BACK", "a:COMPLETED"),
        ("a:STARTED a:COMPLETED b:STARTED b:COMPLETED u:UNDO_STARTED u:UNDONE", "a:COMPLETED"),
        # an attempt to finish an unfinished restore takes its place
        ("a:STARTED b:STARTED", "b:STARTED"),
        ("a:STARTED b:STARTED b:ROLLED_BACK", None),
        ("a:STARTED b:STARTED b:COMPLETED u:UNDO_STARTED u:UNDONE", None),
        ("a:STARTED a:COMPLETED b:STARTED c:STARTED c:ROLLED_BACK", "a:COMPLETED"),
        ("a:STARTED a:COMPLETED u:UNDO_STARTED b:STARTED b:COMPLETED", "b:COMPLETED"),
        ("a:STARTED a:HOLD_RELEASED b:STARTED b:COMPLETED", "b:COMPLETED"),
    ],
)
def test_which_restore_an_undo_takes_back(events: str, in_force: str | None) -> None:
    log = [
        RestoreEvent(index, None, name, execution, None, True, False, "me")  # type: ignore[arg-type]
        for index, (execution, name) in enumerate(item.split(":") for item in events.split())
    ]
    found = manager.restore_in_force(log)
    assert (found and f"{found.execution_id}:{found.event}") == in_force


@pytest.mark.parametrize(
    ("restores", "start", "end", "expected"),
    [
        ({}, 2, 5, {3, 4, 5}),
        ({5: 2}, 2, 7, {6, 7}),  # back to what was loaded
        ({5: 2}, 2, 5, set()),
        ({6: 4}, 2, 8, {3, 4, 7, 8}),  # back to a version that was not loaded yet
        ({5: 2}, 3, 7, None),  # took back a loaded commit
        ({5: 2, 6: 4}, 3, 7, {4, 7}),  # and that was taken back in turn
        ({5: 2, 6: 4}, 2, 7, {3, 4, 7}),
        ({4: 1, 7: 5}, 1, 8, {5, 8}),
        ({5: None}, 2, 7, None),  # by time
        ({4: 1, 5: 2}, 4, 5, None),  # the loaded version is a RESTORE, then one further on
    ],
)
def test_the_commits_that_are_still_in_force(
    restores: dict[int, int | None], start: int, end: int, expected: set[int] | None
) -> None:
    def commit(version: int) -> dict[str, Any]:
        restored = restores.get(version)
        return {
            "operation": "RESTORE" if version in restores else "WRITE",
            "operationParameters": {} if restored is None else {"version": str(restored)},
            "operationMetrics": {},
            "userMetadata": None,
        }

    commits = {version: commit(version) for version in range(10)}
    assert commits_between(commits, start, end) == expected
