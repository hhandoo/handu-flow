"""The mark of a commit that only changed a table's partitioning (QA C48)."""

from __future__ import annotations

import pytest

from handuflow.data_flow_manager.lease import (
    _parse_record,  # pyright: ignore[reportPrivateUsage]
    is_rewrite_commit,
    mirror_user_metadata,
)


@pytest.mark.parametrize("epoch", [None, 7])
def test_only_rewrites_are_marked(epoch: int | None) -> None:
    assert is_rewrite_commit(mirror_user_metadata("run", epoch, rewrite=True))
    assert not is_rewrite_commit(mirror_user_metadata("run", epoch))


def test_a_marked_commit_still_shows_its_lease_epoch() -> None:
    record = _parse_record(3, 1.0, mirror_user_metadata("run", 7, rewrite=True))
    assert record is not None and record.is_mirror and record.epoch == 7


@pytest.mark.parametrize(
    "metadata",
    [None, "", "mine;step=partitioning", mirror_user_metadata("x;step=partitioning", 1)],
    ids=["none", "empty", "user_text", "run_id_with_the_mark"],
)
def test_other_commits_are_not_taken_for_a_rewrite(metadata: str | None) -> None:
    assert not is_rewrite_commit(metadata)
