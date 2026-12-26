"""Whether the loads can go on after a restore.

A restore puts the progress of each load back together with its rows. Two things can still go
wrong afterwards: a feed the restore point does not know keeps rows of the state that was taken
back, and a source may have removed the changes that must be loaded again.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from pyspark.sql import SparkSession

from ..data_flow_manager.lease import strict_session
from ..data_flow_manager.load_strategy.base import (
    SOURCE_TABLE_ID_PROPERTY,
    SOURCE_VERSION_PROPERTY,
)
from ..data_flow_manager.load_strategy.incremental import is_schema_incompatible
from ..data_flow_manager.run_snapshot import TableKind, observe_table
from .models import RestoredTable
from .table_state import TableState, newest_version, reason_of, table_id


def feeds_that_would_append_again(
    spark: SparkSession, tables: Sequence[RestoredTable], feeds: Mapping[str, tuple[str, str, str]]
) -> list[RestoredTable]:
    """A problem for each APPEND_LOAD feed that keeps rows the restore takes from its source.

    ``feeds`` are the feeds the restore point does not cover: target -> (feed, load type,
    source). The rows come back into the source with the next run, and look new to them.
    """

    behind = {table.target.lower() for table in tables if table.status == "PENDING"}
    found: dict[str, tuple[str, str, str]] = {}
    more = True
    while more:
        reached = {
            target: feed
            for target, feed in feeds.items()
            if target not in found and feed[2].lower() in behind
        }
        found |= reached
        behind |= set(reached)
        more = bool(reached)
    problems: list[RestoredTable] = []
    for target, (feed_id, load_type, source) in sorted(found.items()):
        if load_type != "APPEND_LOAD" or observe_table(spark, target).kind is TableKind.MISSING:
            continue
        problem = (
            f"the feed {feed_id} (APPEND_LOAD) is not covered by the restore point and has loaded "
            f"from {source}, which goes back: it would append the same rows again. Drop this "
            "target, so that it is loaded in full again, or take the feed out of the project"
        )
        problems.append(RestoredTable(feed_id, target, "FAILED", error=problem))
    return problems


def progress_problem(spark: SparkSession, source: str, state: TableState) -> str | None:
    """Why a load cannot go on from the progress in ``state``; None when nothing says so."""

    loaded = state.properties.get(SOURCE_VERSION_PROPERTY, "")
    if not loaded.isdigit():
        return None
    try:
        if observe_table(spark, source).kind is not TableKind.DELTA:
            return None
        if state.properties.get(SOURCE_TABLE_ID_PROPERTY) not in (None, table_id(spark, source)):
            return "the source was dropped and created again since"
        if newest_version(spark, source) <= int(loaded):
            return None
        # Opens every file of the changes, so a missing one shows.
        changes = (
            strict_session(spark)
            .read.format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", int(loaded) + 1)
            .table(source)
        )
        changes.groupBy("_change_type").count().collect()
    except Exception as error:  # noqa: BLE001 - it only leads to a warning
        if is_schema_incompatible(error):  # the load reads such a range in parts
            return None
        return (
            f"the changes of the source after version {loaded} cannot be read any more: "
            f"{reason_of(error)}"
        )
    return None
