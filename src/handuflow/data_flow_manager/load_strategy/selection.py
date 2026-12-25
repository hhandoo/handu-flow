"""The custom_selection query of a FULL_LOAD, read at one version of every table.

Delta resolves a table name to the latest version when the query runs. To load exactly
what is recorded, every Delta table the query names is read ``VERSION AS OF`` the version
seen when the load was planned (the declared source: the load's pinned version). A table
that cannot be pinned, such as one read through a view, is read at its latest version. Its
version is noted before the query runs, so a change during the load is seen as a change by
the next run, which loads the target again.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ..housekeeping import quiet_seconds
from ..plan_inspection import (
    has_session_variables,
    named_relations,
    plan_reads,
    substituted,
)
from ..run_snapshot import TableKind, observe_table
from ..single_query import single_query

# Words whose value moves on with time although no table changes. A query with one is loaded
# again on every new day (a word that only looks like one costs a load a day, no more).
_CLOCK = re.compile(
    r"\b(current_date|curdate|current_timestamp|localtimestamp|current_time|localtime|now|"
    r"unix_timestamp|today|yesterday|tomorrow)\b",
    re.IGNORECASE,
)


@dataclass(slots=True)
class Selection:
    """A custom_selection query, ready to run."""

    frame: DataFrame
    #: What the result depends on: ``<digest of the query, its views and the day>`` and for
    #: each table ``;<digest of its id and location>=<version>``. None when that cannot be
    #: told, so the target has to be loaded every time.
    fingerprint: str | None
    #: Location of each table by its digest.
    paths: dict[str, str] = field(default_factory=lambda: dict[str, str]())
    #: Whether the declared source is certain not to be read at another version than the
    #: load's pinned one.
    source_pinned: bool = False


def _table_key(spark: SparkSession, name: str) -> tuple[str, str] | None:
    """(table id, location) of a Delta table: a copied directory keeps the table id."""

    row = spark.sql(f"DESCRIBE DETAIL {name}").first()  # pyright: ignore[reportUnknownMemberType]
    if row is None or not row["id"] or not row["location"]:
        return None
    return str(row["id"]), str(row["location"])


def _pinned_text(spark: SparkSession, text: str, source: str, source_version: int) -> str | None:
    """``text`` with every Delta table it names read at one version."""

    relations = named_relations(spark, text)
    if relations is None:
        return None
    versions: dict[tuple[str, str], int] = {}
    if source_version >= 0:
        key = _table_key(spark, source)
        if key is not None:
            versions[key] = source_version
    seen: dict[str, int | None] = {}
    pinned = text
    for relation in sorted(relations, key=lambda item: item.start, reverse=True):
        name = text[relation.start : relation.end]
        if name not in seen:
            seen[name] = None
            try:
                table = observe_table(spark, name)
                key = _table_key(spark, name) if table.kind is TableKind.DELTA else None
                if key is not None and table.version is not None:
                    seen[name] = versions.setdefault(key, table.version)
            except Exception:  # noqa: BLE001 - not a table by this name: read as it is
                seen[name] = None
        version = seen[name]
        if version is not None:
            pinned = f"{pinned[: relation.end]} VERSION AS OF {version}{pinned[relation.end :]}"
    return pinned


def _digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def plan_selection(
    spark: SparkSession, text: str, *, source: str, source_id: str | None, source_version: int
) -> Selection:
    """Pin the query's tables. Raises what ``single_query`` raises for a bad query.

    ``source`` is the declared source's name, ``source_id`` its Delta table id (None for a
    source that is not a Delta table) and ``source_version`` the load's pinned version.
    """

    resolved = substituted(spark, text)
    query = text if resolved is None else resolved
    # The pinned query comes first: a table's columns can have changed since its version was
    # noted, so the query as written can have other columns now, or fail.
    frame: DataFrame | None = None
    try:
        pinned = _pinned_text(spark, query, source, source_version if source_id else -1)
        if pinned is not None:
            frame = single_query(spark, pinned)
    except Exception:  # noqa: BLE001 - VERSION AS OF is not allowed here: read the latest
        frame = None
    if frame is None:
        # A bad query fails here. Run as written: its variables are Spark's own business.
        frame = single_query(spark, text)

    reads = plan_reads(frame)
    if reads is None:
        return Selection(frame=frame, fingerprint=None)
    source_pinned = source_id is not None and not reads.other
    for read in reads.delta:
        if read.table_id == source_id and not read.fixed:
            source_pinned = False
    if resolved is None or reads.other or None in reads.view_texts or has_session_variables(spark):
        return Selection(frame=frame, fingerprint=None, source_pinned=source_pinned)

    texts = [query, *[view for view in reads.view_texts if view is not None]]
    day = None
    if any(_CLOCK.search(item) for item in texts):
        row = spark.range(1).select(F.current_date().cast("string").alias("day")).first()
        day = row["day"] if row is not None else None
    query_digest = _digest(
        {"texts": texts, "time_zone": spark.conf.get("spark.sql.session.timeZone"), "day": day}
    )
    paths: dict[str, str] = {}
    versions: set[tuple[str, int]] = set()
    for read in reads.delta:
        table = _digest([read.table_id, read.path, read.fixed])[:16]
        paths[table] = read.path
        versions.add((table, read.version))
    return Selection(
        frame=frame,
        fingerprint=";".join([query_digest, *[f"{name}={at}" for name, at in sorted(versions)]]),
        paths=paths,
        source_pinned=source_pinned,
    )


def unchanged_seconds(
    spark: SparkSession, recorded: str | None, selection: Selection
) -> float | None:
    """0 or more when the result is still what was loaded as ``recorded``, else None.

    A table whose version moved on only by handu-flow's own housekeeping commits did not
    change; the number is how many seconds ago the oldest such commit was made.
    """

    if recorded is None or selection.fingerprint is None:
        return None
    if recorded == selection.fingerprint:
        return 0.0
    before, now = recorded.split(";"), selection.fingerprint.split(";")
    if before[0] != now[0] or len(before) != len(now):
        return None
    oldest = 0.0
    for old, new in zip(before[1:], now[1:], strict=True):
        old_table, _, old_version = old.partition("=")
        table, _, version = new.partition("=")
        if old_table != table:
            return None
        if old_version == version:
            continue
        try:
            quiet = quiet_seconds(
                DeltaTable.forPath(spark, selection.paths[table]), int(old_version), int(version)
            )
        except Exception:  # noqa: BLE001 - not certain: load again
            quiet = None
        if quiet is None:
            return None
        oldest = max(oldest, quiet)
    return oldest
