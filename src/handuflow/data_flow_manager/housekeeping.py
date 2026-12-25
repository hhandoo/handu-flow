"""Commits that change no row of a table.

Every run takes and releases a lease on each target, records progress in the target's
properties, and may vacuum it. A feed that reads such a target must not take those
commits for new data: a FULL_LOAD would load its target again, and an APPEND_LOAD
behind that would append every row again.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import functions as F

_OWN_METADATA = "handuflow:"
_OWN_PROPERTY = "handuflow."
# A VACUUM removes files no version in use needs, whoever runs it. An OPTIMIZE changes no
# row either, but is a new version to load up to (docs/load-types.md).
_MAINTENANCE = frozenset({"VACUUM START", "VACUUM END"})
_MERGE_COUNTS = ("numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsDeleted")
# Properties a load sets together with its own ones (LoadStrategy.vacuum_retention_properties).
_RETENTION_PROPERTIES = frozenset(
    {"delta.deletedFileRetentionDuration", "delta.logRetentionDuration"}
)
# Where a source's progress was not recorded for longer than this although its version
# moved on, it is recorded: the version must stay within the source's retained history.
RECORD_AFTER_SECONDS = 24 * 3600


def is_housekeeping(
    operation: str | None,
    user_metadata: str | None,
    parameters: Mapping[str, str] | None,
    metrics: Mapping[str, str] | None,
) -> bool:
    """Whether a commit is maintenance, or one of handu-flow's proven to change no row.

    Anything not certain, such as a commit without metrics, is not. A MERGE of handu-flow
    that only copied rows counts, but can have added a column (see ``quiet_seconds``).
    """

    parameters, metrics = parameters or {}, metrics or {}
    if operation in _MAINTENANCE:
        return True
    if operation in ("SET TBLPROPERTIES", "UNSET TBLPROPERTIES"):
        try:
            names = list(json.loads(parameters.get("properties") or "null"))
        except (TypeError, ValueError):
            return False
        return any(str(name).startswith(_OWN_PROPERTY) for name in names) and all(
            str(name).startswith(_OWN_PROPERTY) or name in _RETENTION_PROPERTIES for name in names
        )
    if user_metadata is None or not user_metadata.startswith(_OWN_METADATA):
        return False
    if operation == "UPDATE":
        counts = {name: value for name, value in metrics.items() if not name.endswith("TimeMs")}
        return "numAddedFiles" in counts and all(str(value) == "0" for value in counts.values())
    if operation == "MERGE":
        return all(str(metrics.get(name)) == "0" for name in _MERGE_COUNTS)
    if operation == "WRITE":  # a lease commit on a table with delta.appendOnly
        return parameters.get("mode") == "Append" and str(metrics.get("numOutputRows")) == "0"
    return False


def quiet_seconds(table: DeltaTable, after: int, upto: int) -> float | None:
    """How long ago the first commit after ``after`` was made, if nothing changed since.

    None when a commit in ``after + 1 .. upto`` may have changed something, or when the
    history does not hold all of them any more. 0.0 for an empty range.
    """

    if upto <= after:
        return 0.0 if upto == after else None
    wanted = set(range(after + 1, upto + 1))
    for _attempt in range(5):
        latest = table.history(1).select("version").first()
        if latest is None:
            return None
        depth = max(int(latest["version"]), upto) - after
        rows: list[Any] = (
            table.history(depth)
            .where(F.col("version").between(after + 1, upto))
            .select(
                "version",
                "operation",
                "userMetadata",
                "operationParameters",
                "operationMetrics",
                (F.unix_micros(F.current_timestamp()) - F.unix_micros("timestamp")).alias("age"),
            )
            .collect()
        )
        if not all(
            is_housekeeping(
                row["operation"],
                row["userMetadata"],
                row["operationParameters"],
                row["operationMetrics"],
            )
            for row in rows
        ):
            return None
        if {int(row["version"]) for row in rows} == wanted:
            if any(row["operation"] == "MERGE" for row in rows) and not _same_columns(
                table, after, upto
            ):
                return None
            return max(0.0, max(int(row["age"]) for row in rows) / 1e6)
        # New commits pushed the oldest out of the window: read again. (Or the log was
        # cleaned up: then this ends without an answer.)
    return None


def _same_columns(table: DeltaTable, first: int, second: int) -> bool:
    location = table.detail().select("location").first()
    if location is None:
        return False
    reader = table.toDF().sparkSession.read.format("delta")
    schemas = [
        reader.option("versionAsOf", version).load(location["location"]).schema
        for version in (first, second)
    ]
    return schemas[0] == schemas[1]
