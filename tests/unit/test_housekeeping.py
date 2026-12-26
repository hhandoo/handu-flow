"""Which commits count as housekeeping (they change no row)."""

from __future__ import annotations

import pytest

from handuflow.data_flow_manager.housekeeping import is_housekeeping

ZERO = {"numAddedFiles": "0", "numRemovedFiles": "0", "numUpdatedRows": "0", "scanTimeMs": "7"}
MERGED = {
    "numTargetRowsInserted": "0",
    "numTargetRowsUpdated": "0",
    "numTargetRowsDeleted": "0",
    "numTargetRowsCopied": "2",
}
LEASE = 'handuflow:lease:{"op":"acquire"}'
OWN = '{"handuflow.sourceVersion":"5","delta.logRetentionDuration":"interval 30 days"}'


@pytest.mark.parametrize(
    ("operation", "metadata", "parameters", "metrics", "expected"),
    [
        ("UPDATE", LEASE, {}, ZERO, True),
        ("UPDATE", LEASE, {}, ZERO | {"numUpdatedRows": "1"}, False),
        ("UPDATE", LEASE, {}, ZERO | {"numDeletionVectorsAdded": "1"}, False),
        ("UPDATE", LEASE, {}, {}, False),
        ("UPDATE", LEASE, None, None, False),
        ("UPDATE", None, {}, ZERO, False),
        ("UPDATE", "someone else", {}, ZERO, False),
        ("WRITE", LEASE, {"mode": "Append"}, {"numOutputRows": "0"}, True),
        ("WRITE", LEASE, {"mode": "Append"}, {"numOutputRows": "2"}, False),
        ("WRITE", LEASE, {"mode": "Overwrite"}, {"numOutputRows": "0"}, False),
        ("WRITE", LEASE, {"mode": "Append"}, {}, False),
        ("DELETE", LEASE, {}, ZERO, False),
        ("SET TBLPROPERTIES", None, {"properties": OWN}, {}, True),
        ("SET TBLPROPERTIES", None, {"properties": '{"handuflow.a":"1","x":"1"}'}, {}, False),
        (
            "SET TBLPROPERTIES",
            None,
            {"properties": '{"delta.logRetentionDuration":"x"}'},
            {},
            False,
        ),
        ("SET TBLPROPERTIES", None, {"properties": "{}"}, {}, False),
        ("SET TBLPROPERTIES", None, {}, {}, False),
        ("UNSET TBLPROPERTIES", None, {"properties": '["handuflow.nextLoadMode"]'}, {}, True),
        ("MERGE", "handuflow:run:1", {}, MERGED, True),
        ("MERGE", "handuflow:run:1", {}, MERGED | {"numTargetRowsUpdated": "1"}, False),
        ("MERGE", "handuflow:run:1", {}, {"numTargetRowsCopied": "2"}, False),
        ("MERGE", None, {}, MERGED, False),
        ("VACUUM START", None, {}, {}, True),
        ("VACUUM END", None, {}, {}, True),
        ("OPTIMIZE", None, {}, {"numAddedFiles": "1"}, False),
        ("REORG", None, {}, ZERO, False),
        ("DELETE", None, {}, {"numDeletedRows": "0"}, False),
        (None, None, None, None, False),
    ],
)
def test_only_proven_housekeeping_counts(
    operation, metadata, parameters, metrics, expected
) -> None:
    assert is_housekeeping(operation, metadata, parameters, metrics) is expected


@pytest.mark.parametrize(
    ("metadata", "mode", "metrics", "expected"),
    [
        ('handuflow:lease:{"op":"renew"}', "Append", {}, True),
        ('handuflow:lease:{"op":"renew"}', "Append", {"numOutputRows": "3"}, False),
        ('handuflow:lease:{"op":"renew"}', "Overwrite", {}, False),
        ('handuflow:lease:{"op":"acquire"}', "Append", {}, False),
        ("handuflow:lease:[1]", "Append", {}, False),
        ("handuflow:lease:{", "Append", {}, False),
        ("handuflow:run:1", "Append", {}, False),
        (None, "Append", {}, False),
    ],
)
def test_a_commit_without_metrics_is_only_known_from_a_renewal(
    metadata: str | None, mode: str, metrics: dict[str, str], expected: bool
) -> None:
    """A renewal made on the driver writes no file, so Delta records no metrics for it."""

    assert is_housekeeping("WRITE", metadata, {"mode": mode}, metrics) is expected
