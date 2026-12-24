"""The custom_selection query of a FULL_LOAD, read at one version of every table.

Delta resolves a table name to the latest version when the query runs. To load exactly
what is recorded, every Delta table the query names is read ``VERSION AS OF`` the version
seen when the load was planned (the declared source: the load's pinned version). A table
that cannot be pinned, because it is read through a view, is read at its latest version.
Its version is noted before the query runs, so a change during the load is seen as a
change by the next run, which loads the target again.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ..plan_inspection import named_relations, plan_reads
from ..run_snapshot import ObservedTable, observe_table
from ..single_query import NotAQuery, single_query

# Functions whose value moves on with time although no table changes. A query with one is
# loaded again on every new day.
_CLOCK = re.compile(
    r"\b(current_date|curdate|current_timestamp|localtimestamp|current_time|now)\b", re.IGNORECASE
)


@dataclass(slots=True)
class Selection:
    """A custom_selection query, ready to run."""

    frame: DataFrame
    #: Names what the result depends on (the query, each table's id and version, the day);
    #: None when that cannot be told, so the target has to be loaded every time.
    fingerprint: str | None
    #: Whether the declared source is certain not to be read at another version than the
    #: load's pinned one.
    source_pinned: bool = False


def _pinned_text(
    spark: SparkSession, text: str, source: tuple[str | None, int]
) -> tuple[str, dict[str, int]] | None:
    """``text`` with every Delta table it names at a version, and table id -> version."""

    relations = named_relations(spark, text)
    if relations is None:
        return None
    source_id, source_version = source
    versions: dict[str, int] = {}
    seen: dict[str, ObservedTable | None] = {}
    pinned = text
    for relation in sorted(relations, key=lambda item: item.start, reverse=True):
        name = text[relation.start : relation.end]
        if name not in seen:
            try:
                seen[name] = observe_table(spark, name)
            except Exception:  # noqa: BLE001 - a view or no Delta table: plan_reads tells
                seen[name] = None
        table = seen[name]
        if table is None or table.table_id is None or table.version is None:
            continue
        version = versions.setdefault(
            table.table_id, source_version if table.table_id == source_id else table.version
        )
        pinned = f"{pinned[: relation.end]} VERSION AS OF {version}{pinned[relation.end :]}"
    return pinned, versions


def _digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def plan_selection(
    spark: SparkSession, text: str, *, source_id: str | None, source_version: int
) -> Selection:
    """Pin the query's tables. Raises what ``single_query`` raises for a bad query."""

    original = single_query(spark, text)  # a bad query fails here, with its own text
    versions: dict[str, int] = {}
    frame = original
    try:
        pinned = _pinned_text(spark, text, (source_id, source_version))
        if pinned is not None:
            candidate = single_query(spark, pinned[0])
            if candidate.schema == original.schema:
                frame, versions = candidate, pinned[1]
    except NotAQuery:
        raise
    except Exception:  # noqa: BLE001 - VERSION AS OF is not allowed here: read the latest
        frame, versions = original, {}

    reads = plan_reads(frame)
    if reads is None:
        return Selection(frame=frame, fingerprint=None)
    latest: list[ObservedTable] = []
    known = not reads.other and None not in reads.view_texts
    for name in reads.latest_delta:
        table = None
        if name is not None:
            try:
                table = observe_table(spark, name)
            except Exception:  # noqa: BLE001 - unknown: load every time
                table = None
        if name is None or table is None or table.table_id is None or table.version is None:
            known = False
            continue
        latest.append(table)
    texts = [text, *[view for view in reads.view_texts if view is not None]]
    day = None
    if any(_CLOCK.search(item) for item in texts):
        row = spark.range(1).select(F.current_date().cast("string").alias("day")).first()
        day = row["day"] if row is not None else None
    fingerprint = _digest(
        {
            "texts": texts,
            "versions": versions,
            "latest": sorted((str(table.table_id), table.version) for table in latest),
            "day": day,
        }
    )
    source_pinned = (
        source_id is not None
        and len(latest) == len(reads.latest_delta)
        and all(table.table_id != source_id for table in latest)
        and not reads.other
    )
    return Selection(
        frame=frame, fingerprint=fingerprint if known else None, source_pinned=source_pinned
    )
