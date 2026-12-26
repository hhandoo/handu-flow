"""Take a run snapshot (C18) and guard SQL that cannot be pinned.

``resolve_snapshot`` pins every source table of a run once, before PRE_LOAD
(see ``handuflow.dataclasses.run_snapshot`` for the model). For each feed:

* A source that is the target of a feed in the feed's ``depends_on`` closure is
  **chained**: its pre-run version is pinned for the PRE_LOAD checks only, with a
  WARNING when the feed has PRE_LOAD checks.
* A source that another feed of the run writes, but that is not in the closure,
  is an **undeclared chain**: it is pinned like an external source, with a
  WARNING, because the read and the write are not ordered.
* Any other Delta source is **pinned**: table id, latest version, table id again,
  once more if the id changed in between.
* A view, a source that is not Delta (by its configured format or by DESCRIBE
  DETAIL) or a missing source is **unpinned**: checks and load read the latest
  data, as without a snapshot. A view or non-Delta source logs a WARNING when the
  feed has PRE_LOAD checks; a missing source is left to the checks and the load,
  which raise their usual not-found errors.

A Delta source whose history cannot be read raises HF-LOAD-009 SOURCE_UNREADABLE,
as in a load without a snapshot.

``guard_custom_check`` and ``guard_custom_selection`` are the version sandwich for
user SQL, which always reads the latest version of a table: the pinned tables must
be at their pinned version (and table id) before the SQL runs and after it ran, so
the SQL saw exactly the pinned versions of those tables. They raise HF-DATA-QUALITY-017
SOURCE_CHANGED_DURING_CHECK and HF-LOAD-026 SOURCE_CHANGED_SINCE_CHECKS. Tables the
SQL reads that are not passed in are not guarded.

``classify_progress_ahead`` is the superseded rule: when the target already
recorded a source version newer than the snapshot's, decide between "another run
loaded past this snapshot" (HF-LOAD-022 CONCURRENT_LOAD) and a genuine regression
(HF-LOAD-010 SOURCE_VERSION_REGRESSED).

Nothing in this module writes to a table.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, cast

from delta.tables import DeltaTable
from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession

from ..dataclasses.address import (
    Address,
    TableIdentity,
    quote_identifier,
    split_table_identifier,
    table_identity,
)
from ..dataclasses.run_snapshot import (
    FeedSource,
    PinnedTable,
    RunSnapshot,
    SourceKind,
    UnpinnedReason,
)
from ..platform.configurator import ConfigurationContext
from ..platform.exceptions import (
    DataFlowError,
    DataQualityError,
    DataQualityErrors,
    HanduflowError,
    LoadErrors,
    PlanningErrors,
)
from .dataclass.load_manifest import LoadManifest
from .housekeeping import quiet_seconds
from .plan_inspection import file_folders, named_relations, plan_reads, substituted
from .sql_files import read_sql_file, sql_file_path

# Spark's built-in session catalog, and the prefix of catalog configurations.
_SESSION_CATALOG = "spark_catalog"
_CATALOG_CONF_PREFIX = "spark.sql.catalog."

# Spark error conditions meaning "this identifier names no table": the table, its
# namespace or its catalog does not exist, or the namespace has more parts than the
# catalog supports. The same list as _TABLE_NOT_FOUND_CONDITIONS in
# data_quality/base.py (a unit test keeps the two equal), so the snapshot calls a
# source missing exactly when a data quality check reports TABLE_NOT_FOUND.
_NOT_FOUND_CONDITIONS = (
    "TABLE_OR_VIEW_NOT_FOUND",
    "SCHEMA_NOT_FOUND",
    "CATALOG_NOT_FOUND",
    "REQUIRES_SINGLE_PART_NAMESPACE",
)
_VIEW_CONDITIONS = ("EXPECT_TABLE_NOT_VIEW",)

# How often a pin is read again when the table id changed while it was read.
_PIN_ATTEMPTS = 2


@dataclass(frozen=True, slots=True)
class SessionCatalogs:
    """The catalogs a feed address can resolve to in a Spark session."""

    current: str
    known: frozenset[str]


def session_catalogs(spark: SparkSession) -> SessionCatalogs:
    """Return the current catalog and the catalog names of a Spark session.

    The same names validation uses: the session catalog, the current catalog,
    the catalogs Spark has loaded and those configured with
    ``spark.sql.catalog.<name>``. All lower case.
    """

    current = str(spark.catalog.currentCatalog())
    names = {_SESSION_CATALOG, current}
    names.update(str(entry.name) for entry in spark.catalog.listCatalogs())
    conf = cast(dict[str, str], cast(Any, spark.conf).getAll)
    names.update(
        key[len(_CATALOG_CONF_PREFIX) :]
        for key in conf
        if key.startswith(_CATALOG_CONF_PREFIX) and "." not in key[len(_CATALOG_CONF_PREFIX) :]
    )
    return SessionCatalogs(
        current=current.lower(),
        known=frozenset(name.lower() for name in names if name),
    )


def address_identity(address: Address, catalogs: SessionCatalogs) -> TableIdentity:
    """Return the identity of a feed address (``address.table_identity``).

    Raises ValueError for a name that validation rejects (a stray backtick).
    """

    return table_identity(
        address.catalog,
        list(address.namespace),
        address.name,
        current_catalog=catalogs.current,
        known_catalogs=catalogs.known,
    )


# ------------------------------------------------------------------ observing


class TableKind(StrEnum):
    """What a table identifier names right now."""

    DELTA = "DELTA"
    NOT_DELTA = "NOT_DELTA"
    VIEW = "VIEW"
    MISSING = "MISSING"


@dataclass(frozen=True, slots=True)
class ObservedTable:
    """A table as one read found it. ``version`` is set for Delta tables only."""

    kind: TableKind
    table_id: str | None = None
    version: int | None = None


def _condition(error: BaseException) -> str:
    if isinstance(error, AnalysisException):
        return error.getCondition() or ""
    return ""


def _namespace_of(table_identifier: str) -> str:
    """The namespace identifier of a backtick-quoted table identifier, or "".

    For example ```c`.`db`.`t``` gives ```c`.`db```. An identifier that is not
    fully backtick-quoted (as ``Address.table_identifier`` writes it, inner
    backticks doubled) gives "".
    """

    try:
        parts = split_table_identifier(table_identifier)
    except ValueError:
        return ""
    if len(parts) < 2 or ".".join(quote_identifier(part) for part in parts) != table_identifier:
        return ""
    return ".".join(quote_identifier(part) for part in parts[:-1])


def _is_missing(spark: SparkSession, table_identifier: str, error: BaseException) -> bool:
    """Whether a failed DESCRIBE DETAIL means the table does not exist.

    Decided as the data quality checks decide TABLE_NOT_FOUND
    (``BaseDataQualityCheck`` in data_quality/base.py): the error's condition is a
    not-found condition, or ``catalog.tableExists`` answers False, or it raises a
    not-found condition, or it raises and ``catalog.databaseExists`` says the
    namespace does not exist. A failure of ``databaseExists`` itself means "not
    known" (False), so the caller re-raises the original error.
    """

    if _condition(error).startswith(_NOT_FOUND_CONDITIONS):
        return True
    try:
        return not bool(spark.catalog.tableExists(table_identifier))
    except Exception as exists_error:  # noqa: BLE001 - only decides how the caller reports
        if _condition(exists_error).startswith(_NOT_FOUND_CONDITIONS):
            return True
    namespace = _namespace_of(table_identifier)
    if not namespace:
        return False
    try:
        return not bool(spark.catalog.databaseExists(namespace))
    except Exception:  # noqa: BLE001 - "not known": the caller re-raises the original error
        return False


def _describe(spark: SparkSession, table_identifier: str) -> ObservedTable:
    """DESCRIBE DETAIL a table: its kind and table id (no version).

    MISSING when the table does not exist, decided as the data quality checks
    decide TABLE_NOT_FOUND (``_is_missing``); VIEW for a view. Any other failure
    is re-raised unchanged.
    """

    try:
        row = spark.sql(  # pyright: ignore[reportUnknownMemberType]
            f"DESCRIBE DETAIL {table_identifier}"
        ).first()
    except Exception as error:
        if _condition(error).startswith(_VIEW_CONDITIONS):
            return ObservedTable(TableKind.VIEW)
        if _is_missing(spark, table_identifier, error):
            return ObservedTable(TableKind.MISSING)
        raise
    if row is None:
        return ObservedTable(TableKind.MISSING)
    table_format = str(row["format"] or "")
    table_id = cast(str | None, row["id"])
    if table_format.lower() != "delta":
        return ObservedTable(TableKind.NOT_DELTA, table_id=table_id)
    return ObservedTable(TableKind.DELTA, table_id=table_id)


def _latest_version(spark: SparkSession, table_identifier: str) -> int | None:
    """The latest Delta version, or None when the table no longer exists."""

    try:
        row = DeltaTable.forName(spark, table_identifier).history(1).select("version").first()
    except AnalysisException as error:
        if _condition(error).startswith(_NOT_FOUND_CONDITIONS):
            return None
        raise
    if row is None:
        raise RuntimeError(f"the Delta history of {table_identifier} has no commit")
    return int(row["version"])


class TableReplacedWhileRead(RuntimeError):
    """The table id changed while the version was read, on every attempt."""


def observe_table(spark: SparkSession, table_identifier: str) -> ObservedTable:
    """Return what a table identifier names now, with its latest version if it is Delta.

    The table id is read before and after the version, and the read is repeated
    once when the two ids differ (the table was replaced in between), so the
    version belongs to the table id returned. Raises the underlying error when
    DESCRIBE DETAIL or the Delta history fails for any reason other than the
    table not existing or being a view, and TableReplacedWhileRead when the
    table was replaced during every attempt.
    """

    for _ in range(_PIN_ATTEMPTS):
        first = _describe(spark, table_identifier)
        if first.kind is not TableKind.DELTA:
            return first
        version = _latest_version(spark, table_identifier)
        second = _describe(spark, table_identifier)
        if version is not None and second.kind is TableKind.DELTA:
            if second.table_id == first.table_id:
                return ObservedTable(TableKind.DELTA, table_id=first.table_id, version=version)
    raise TableReplacedWhileRead(
        f"{table_identifier} was replaced while its version was read, {_PIN_ATTEMPTS} times"
    )


# ------------------------------------------------------------------ resolving

_UNPINNED_REASONS = {
    TableKind.VIEW: UnpinnedReason.VIEW,
    TableKind.NOT_DELTA: UnpinnedReason.NOT_DELTA,
    TableKind.MISSING: UnpinnedReason.MISSING,
}


def pin_table(
    spark: SparkSession,
    address: Address,
    identity: TableIdentity,
    *,
    feed_ids: Sequence[str] = (),
) -> PinnedTable:
    """Pin one source table: its latest Delta version and table id, or why it has none.

    A source whose configured format is not ``delta`` is not read at all
    (NOT_DELTA), as the load strategies treat it. Raises HF-LOAD-009
    SOURCE_UNREADABLE (with the cause) when the table cannot be described or its
    Delta history cannot be read.
    """

    table_identifier = address.table_identifier
    if address.format.strip().lower() != "delta":
        return PinnedTable(
            identity, table_identifier, None, unpinned_reason=UnpinnedReason.NOT_DELTA
        )
    try:
        observed = observe_table(spark, table_identifier)
    except Exception as error:
        raise DataFlowError(
            LoadErrors.SOURCE_UNREADABLE,
            cause=error,
            feed_ids=tuple(feed_ids),
            table=table_identifier,
            reason=f"the run snapshot could not read the source's Delta version: {error}",
        ) from error
    if observed.kind is TableKind.DELTA:
        return PinnedTable(identity, table_identifier, observed.version, observed.table_id)
    return PinnedTable(
        identity,
        table_identifier,
        None,
        table_id=observed.table_id,
        unpinned_reason=_UNPINNED_REASONS[observed.kind],
    )


def _depends_on(manifest: LoadManifest) -> list[str]:
    """The feed's depends_on ids, read as the load planner reads them."""

    raw: object = getattr(manifest.feed_meta, "depends_on", None)
    if not raw:
        return []
    if isinstance(raw, str):
        return [raw]
    return [str(dependency) for dependency in cast(Iterable[object], raw) if dependency]


def dependency_closure(manifests: Sequence[LoadManifest]) -> dict[str, frozenset[str]]:
    """Return, for every feed, the ids of all feeds it depends on, directly or not.

    Unknown ids and cycles are left to the load planner, which rejects them; here
    an unknown id is ignored and a cycle simply ends the walk. Raises HF-PLAN
    DUPLICATE_UNIQUE_IDENTIFIER when two feeds share an id.
    """

    direct: dict[str, list[str]] = {}
    for manifest in manifests:
        feed_id = manifest.feed_meta.unique_identifier
        if feed_id in direct:
            raise DataFlowError(
                PlanningErrors.DUPLICATE_UNIQUE_IDENTIFIER, unique_identifier=feed_id
            )
        direct[feed_id] = _depends_on(manifest)

    closure: dict[str, frozenset[str]] = {}
    for feed_id in direct:
        seen: set[str] = set()
        pending = list(direct[feed_id])
        while pending:
            dependency = pending.pop()
            if dependency in seen or dependency not in direct or dependency == feed_id:
                continue
            seen.add(dependency)
            pending.extend(direct[dependency])
        closure[feed_id] = frozenset(seen)
    return closure


def resolve_snapshot(
    spark: SparkSession,
    manifests: Sequence[LoadManifest],
    *,
    run_id: str,
    logger: logging.Logger,
    pre_load_feeds: Collection[str] = (),
    catalogs: SessionCatalogs | None = None,
    lease_epochs: Mapping[TableIdentity, int] | None = None,
) -> RunSnapshot:
    """Pin every source of the run once and return the run snapshot.

    ``pre_load_feeds`` are the ids of the feeds that have PRE_LOAD checks; only
    they get the WARNINGs about chained and unpinnable sources. ``lease_epochs``
    (target identity -> lease epoch held by this run) only adds the epochs to the
    INFO line of each pin. Each table is read once, however many feeds read it.
    Raises HF-LOAD-009 SOURCE_UNREADABLE when a Delta source's version cannot be
    read; nothing is written.
    """

    catalogs = catalogs or session_catalogs(spark)
    closure = dependency_closure(manifests)
    pre_load = frozenset(pre_load_feeds)
    epochs = lease_epochs or {}

    sources: dict[str, TableIdentity] = {}
    writers: dict[TableIdentity, str] = {}
    targets: dict[str, TableIdentity] = {}
    readers: dict[TableIdentity, list[LoadManifest]] = {}
    for manifest in manifests:
        feed_id = manifest.feed_meta.unique_identifier
        source = address_identity(manifest.source_address, catalogs)
        target = address_identity(manifest.target_address, catalogs)
        sources[feed_id] = source
        targets[feed_id] = target
        writers.setdefault(target, feed_id)
        readers.setdefault(source, []).append(manifest)

    tables: dict[TableIdentity, PinnedTable] = {}
    for identity, reading in readers.items():
        feed_ids = [manifest.feed_meta.unique_identifier for manifest in reading]
        pin = pin_table(spark, reading[0].source_address, identity, feed_ids=feed_ids)
        tables[identity] = pin
        if not pin.is_pinned and pin.unpinned_reason is not UnpinnedReason.MISSING:
            # Once, before the checks: the load must not read files the checks did not see.
            refresh_files(spark, pin.table_identifier, f"Feeds {', '.join(feed_ids)}", logger)
        _log_pin(logger, run_id, pin, feed_ids, [epochs.get(targets[f]) for f in feed_ids])

    feeds: dict[str, FeedSource] = {}
    for manifest in manifests:
        feed_id = manifest.feed_meta.unique_identifier
        source = sources[feed_id]
        pin = tables[source]
        writer = writers.get(source)
        if writer is not None and writer != feed_id and writer in closure[feed_id]:
            feeds[feed_id] = FeedSource(feed_id, source, SourceKind.CHAINED, upstream_feed=writer)
            if feed_id in pre_load:
                logger.warning(
                    "Run %s, feed %s: its PRE_LOAD checks read %s as it was before feed %s "
                    "loads it in this run (version %s); the rows this feed loads are only "
                    "covered by POST_LOAD checks.",
                    run_id,
                    feed_id,
                    pin.display_name,
                    writer,
                    pin.version if pin.is_pinned else f"latest, {pin.unpinned_reason}",
                )
            continue

        undeclared = writer if writer is not None and writer != feed_id else None
        kind = SourceKind.PINNED if pin.is_pinned else SourceKind.UNPINNED
        feeds[feed_id] = FeedSource(feed_id, source, kind, undeclared_writer=undeclared)
        if undeclared is not None:
            # The writer depends on this feed: this feed is loaded first, so it reads
            # the source before the write. Otherwise nothing orders the two.
            order = (
                f"this feed is loaded before feed {undeclared}, which depends on it"
                if feed_id in closure.get(undeclared, frozenset())
                else "nothing orders this feed's read before or after that feed's write"
            )
            logger.warning(
                "Run %s, feed %s: its source %s is the target of feed %s, which is not in its "
                "depends_on; the source is pinned before the run (version %s), and %s. "
                "Add %s to depends_on to load that feed's output in the same run.",
                run_id,
                feed_id,
                pin.display_name,
                undeclared,
                pin.version,
                order,
                undeclared,
            )
        if not pin.is_pinned and pin.unpinned_reason is not UnpinnedReason.MISSING:
            level = logging.WARNING if feed_id in pre_load else logging.INFO
            logger.log(
                level,
                "Run %s, feed %s: source %s cannot be pinned (%s); its checks and its load "
                "each read the latest data, which can differ if the source changes in between.",
                run_id,
                feed_id,
                pin.display_name,
                pin.unpinned_reason,
            )

    return RunSnapshot(run_id=run_id, tables=tables, feeds=feeds, pre_load_feeds=pre_load)


def refresh_files(
    spark: SparkSession, table_identifier: str, readers: str, logger: logging.Logger
) -> None:
    """Make Spark list the files of a table that is not Delta, or of a view of one, again.

    Spark remembers the files of such a table (CSV, Parquet, ...) for the whole session, so a
    later run in it would read the old rows and report success. ``readers`` says who reads the
    table, for the log. A missing table is left to them to report.
    """

    try:
        spark.catalog.refreshTable(table_identifier)
        # For a table the user cached, refreshTable works only once in a session: the cache
        # goes on with the file list it was built with. Refreshing its folder builds it again.
        for folder in file_folders(spark.table(table_identifier)):
            spark.catalog.refreshByPath(folder)
    except Exception as error:  # noqa: BLE001 - a broken table is reported by its reader
        if not _is_missing(spark, table_identifier, error):
            logger.warning(
                "%s: Spark could not refresh %s (%s). If its files changed during this Spark "
                "session, old rows may be read.",
                readers,
                table_identifier,
                error,
            )


def refresh_query_files(
    spark: SparkSession,
    queries: Iterable[tuple[str, str]],
    logger: logging.Logger,
    tables: Iterable[tuple[str, str]] = (),
) -> None:
    """``refresh_files`` for every table that is not Delta and that user SQL reads.

    ``queries`` are (who runs it, SQL text), ``tables`` (who reads it, table name). A query
    that cannot be parsed is left to its reader to report.
    """

    readers: dict[str, list[str]] = {}
    for reader, text in queries:
        query = substituted(spark, text) or text
        for relation in named_relations(spark, query) or ():
            readers.setdefault(query[relation.start : relation.end], []).append(reader)
    for reader, name in tables:
        readers.setdefault(name, []).append(reader)
    for name, reading in readers.items():
        try:
            reads = plan_reads(spark.table(name))
        except Exception as error:  # noqa: BLE001 - missing or broken: its reader reports it
            logger.debug("%s, read by %s, cannot be refreshed: %s", name, reading, error)
            continue
        if reads is None or reads.other:
            refresh_files(spark, name, ", ".join(dict.fromkeys(reading)), logger)


def _selection_queries(
    context: ConfigurationContext, manifests: Iterable[LoadManifest]
) -> list[tuple[str, str]]:
    """(feed, SQL text) of every custom_selection. The load reports a file it cannot read."""

    queries: list[tuple[str, str]] = []
    for manifest in manifests:
        selection = manifest.feed_specs.custom_selection
        if selection is None or not selection.enabled or not (selection.sql_file or "").strip():
            continue
        path = sql_file_path(context, str(selection.sql_file).strip())
        try:
            text = read_sql_file(context, path)
        except Exception as error:  # noqa: BLE001 - see above
            context.logging.logger.debug("The SQL file %s cannot be read: %s", path, error)
            continue
        queries.append((f"Feed {manifest.feed_meta.unique_identifier}", text))
    return queries


def resolve_run_snapshot(
    context: ConfigurationContext,
    manifests: Sequence[LoadManifest],
    *,
    pre_load_feeds: Collection[str] = (),
    lease_epochs: Mapping[TableIdentity, int] | None = None,
) -> RunSnapshot:
    """``resolve_snapshot`` with the run id, Spark session and logger of a context.

    Also lists the files of the other tables a custom_selection reads again.
    """

    refresh_query_files(
        context.spark_config.spark, _selection_queries(context, manifests), context.logging.logger
    )
    return resolve_snapshot(
        context.spark_config.spark,
        manifests,
        run_id=context.run_id,
        logger=context.logging.logger,
        pre_load_feeds=pre_load_feeds,
        lease_epochs=lease_epochs,
    )


def _log_pin(
    logger: logging.Logger,
    run_id: str,
    pin: PinnedTable,
    feed_ids: Sequence[str],
    epochs: Sequence[int | None],
) -> None:
    held = sorted({epoch for epoch in epochs if epoch is not None})
    lease = f", lease epochs {held}" if held else ""
    if pin.is_pinned:
        logger.info(
            "Run %s pinned source %s at version %s (table id %s) for feeds %s%s.",
            run_id,
            pin.display_name,
            pin.version,
            pin.table_id,
            ", ".join(feed_ids),
            lease,
        )
    else:
        logger.info(
            "Run %s did not pin source %s (%s) for feeds %s%s.",
            run_id,
            pin.display_name,
            pin.unpinned_reason,
            ", ".join(feed_ids),
            lease,
        )


# ------------------------------------------------------------ version sandwich


@dataclass(frozen=True, slots=True)
class TableMove:
    """A pinned table found away from its pin, ``before`` or ``after`` the guarded SQL.

    ``seen_version`` is None when the table is gone or no longer a Delta table.
    """

    pin: PinnedTable
    when: str
    seen_version: int | None
    seen_table_id: str | None

    @property
    def replaced(self) -> bool:
        """Whether the table is no longer the pinned table (other id, gone, or not Delta)."""

        return self.seen_version is None or self.seen_table_id != self.pin.table_id

    def describe(self) -> dict[str, object]:
        return {
            "table": self.pin.display_name,
            "when": self.when,
            "pinned_version": self.pin.version,
            "seen_version": self.seen_version,
            "replaced": self.replaced,
        }


def find_moves(spark: SparkSession, pins: Iterable[PinnedTable], when: str) -> list[TableMove]:
    """Return the pinned tables that changed since the pin.

    That is another latest version or table id, but not a newer version made only by commits
    that change no row, such as another run's lease on the table (housekeeping.py).
    Unpinned pins are ignored. A table that is gone, no longer Delta, or replaced
    while it is read counts as moved; any other read failure propagates.
    """

    moves: list[TableMove] = []
    for pin in pins:
        if not pin.is_pinned:
            continue
        try:
            observed = observe_table(spark, pin.table_identifier)
        except TableReplacedWhileRead:
            moves.append(TableMove(pin, when, None, None))
            continue
        if observed.kind is not TableKind.DELTA:
            moves.append(TableMove(pin, when, None, observed.table_id))
        elif observed.table_id != pin.table_id or not _only_housekeeping(
            spark, pin, observed.version
        ):
            moves.append(TableMove(pin, when, observed.version, observed.table_id))
    return moves


def _only_housekeeping(spark: SparkSession, pin: PinnedTable, version: int | None) -> bool:
    if version == pin.version:
        return True
    if version is None or pin.version is None:
        return False
    try:
        table = DeltaTable.forName(spark, pin.table_identifier)
        return quiet_seconds(table, pin.version, version) is not None
    except Exception:  # noqa: BLE001 - not certain: the table counts as moved
        return False


def guard_versions[T](
    spark: SparkSession,
    pins: Iterable[PinnedTable],
    action: Callable[[], T],
    *,
    on_moved: Callable[[list[TableMove]], HanduflowError],
) -> T:
    """Run ``action`` only if the pinned tables are at their pins before and after it.

    ``action`` must execute its queries (count, collect or write), not only define
    them: a DataFrame over a Delta table reads the version that is latest when it
    executes. When a table moved before the action, the action is not run; when
    one moved while it ran, its result is discarded. Either way the error
    ``on_moved`` builds from the moves is raised. Errors of the action propagate
    unchanged. Unpinned pins are not guarded.
    """

    guarded = list({pin.identity: pin for pin in pins if pin.is_pinned}.values())
    moves = find_moves(spark, guarded, "before")
    if moves:
        raise on_moved(moves)
    result = action()
    moves = find_moves(spark, guarded, "after")
    if moves:
        raise on_moved(moves)
    return result


def _move_context(moves: Sequence[TableMove]) -> dict[str, Any]:
    return {
        "tables": tuple(move.pin.display_name for move in moves),
        "moved_identities": tuple(move.pin.identity for move in moves),
        "moves": tuple(move.describe() for move in moves),
    }


def guard_custom_check[T](
    spark: SparkSession,
    pins: Iterable[PinnedTable],
    action: Callable[[], T],
    *,
    feed_id: str,
    check: str,
) -> T:
    """``guard_versions`` for a custom_check; raises HF-DATA-QUALITY-017 on a move.

    The error context names the moved tables (``tables``, ``moved_identities``)
    and, per table, the pinned and the seen version (``moves``).
    """

    def moved(moves: list[TableMove]) -> HanduflowError:
        return DataQualityError(
            DataQualityErrors.SOURCE_CHANGED_DURING_CHECK,
            feed_id=feed_id,
            check=check,
            **_move_context(moves),
        )

    return guard_versions(spark, pins, action, on_moved=moved)


def guard_custom_selection[T](
    spark: SparkSession,
    pins: Iterable[PinnedTable],
    action: Callable[[], T],
    *,
    feed_id: str,
) -> T:
    """``guard_versions`` for a custom_selection; raises HF-LOAD-026 on a move.

    The action is the only execution of the selection SQL (writing the staging
    table), so a move before it means nothing is staged.
    """

    def moved(moves: list[TableMove]) -> HanduflowError:
        return DataFlowError(
            LoadErrors.SOURCE_CHANGED_SINCE_CHECKS,
            feed_id=feed_id,
            reason="custom_selection would read, or read, a source version other than the pinned",
            **_move_context(moves),
        )

    return guard_versions(spark, pins, action, on_moved=moved)


def source_replaced_error(
    feed_id: str, pin: PinnedTable, seen_table_id: str | None
) -> DataFlowError:
    """HF-LOAD-026 for a pinned source whose table id is no longer the pinned one."""

    return DataFlowError(
        LoadErrors.SOURCE_CHANGED_SINCE_CHECKS,
        feed_id=feed_id,
        table=pin.display_name,
        pinned_version=pin.version,
        pinned_table_id=pin.table_id,
        seen_table_id=seen_table_id,
        reason="the source table was replaced after it was pinned",
    )


# ------------------------------------------------------------- superseded rule


class ProgressAhead(StrEnum):
    """Why a target's recorded source version is newer than the version a load pinned."""

    SUPERSEDED = "SUPERSEDED"
    """Another run loaded past this run's snapshot: HF-LOAD-022 CONCURRENT_LOAD."""

    REGRESSED = "REGRESSED"
    """The source went back in time or was replaced: HF-LOAD-010 SOURCE_VERSION_REGRESSED."""


def classify_progress_ahead(
    *,
    pinned_version: int,
    recorded_version: int,
    pinned_from_snapshot: bool,
    source_table_id_unchanged: bool,
    latest_version: int | None,
) -> ProgressAhead:
    """Apply the superseded rule to a target whose progress L is ahead of the pin V.

    SUPERSEDED when V came from the run snapshot, the source's table id is the
    recorded one and the source's latest version is at least L: the source did not
    go back, another run simply loaded a newer version after this run pinned V.
    Anything else is REGRESSED. Raises ValueError when L is not above V.
    """

    if recorded_version <= pinned_version:
        raise ValueError(
            f"recorded version {recorded_version} is not ahead of the pin {pinned_version}"
        )
    if (
        pinned_from_snapshot
        and source_table_id_unchanged
        and latest_version is not None
        and latest_version >= recorded_version
    ):
        return ProgressAhead.SUPERSEDED
    return ProgressAhead.REGRESSED


def superseded_error(
    *, feed_id: str, target: str, pinned_version: int, recorded_version: int
) -> DataFlowError:
    """HF-LOAD-022 CONCURRENT_LOAD for a load whose snapshot another run loaded past."""

    return DataFlowError(
        LoadErrors.CONCURRENT_LOAD,
        feed_id=feed_id,
        target=target,
        pinned_version=pinned_version,
        recorded_version=recorded_version,
        reason=(
            f"another run loaded source version {recorded_version}, newer than this run's "
            f"snapshot version {pinned_version}; nothing was written"
        ),
    )
