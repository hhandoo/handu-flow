"""The run snapshot: the source versions one run pins once, before PRE_LOAD (C18).

A run snapshot is taken once per run, before any PRE_LOAD check. It records, for
every source table of the run, the Delta version the run pinned, and for every
feed how that pin is used:

* ``PINNED``: an external Delta source. The PRE_LOAD checks and the load both
  read the pinned version.
* ``CHAINED``: the source is the target of a feed in this feed's ``depends_on``
  closure, so it is written earlier in the same run. The PRE_LOAD checks read the
  table as it was before the run (the pinned version); the load does not use the
  snapshot and pins the version it finds when it starts, after the upstream feed
  committed, as ``depends_on`` promises.
* ``UNPINNED``: the source cannot be pinned (a view, a table that is not Delta,
  or a table that does not exist yet). Checks and load read the latest data, as
  they did before the run snapshot existed.

Pins are keyed by table identity (``address.table_identity``), so two feeds that
read the same source share one pin. Every object here is immutable; ``with_targets``
and ``repinned`` return new snapshots.

The snapshot is per-table pins taken in one pass, not a consistent cut across
tables: two sources are pinned one after the other.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from enum import StrEnum
from types import MappingProxyType

from .address import TableIdentity


class UnpinnedReason(StrEnum):
    """Why a source table has no pinned version."""

    VIEW = "VIEW"
    """The source is a view; a view has no Delta version."""

    NOT_DELTA = "NOT_DELTA"
    """The source is not a Delta table (by its configured or its actual format)."""

    MISSING = "MISSING"
    """The source does not exist when the snapshot is taken."""


class SourceKind(StrEnum):
    """How a feed uses its source's pin."""

    PINNED = "PINNED"
    CHAINED = "CHAINED"
    UNPINNED = "UNPINNED"


def display_identity(identity: TableIdentity) -> str:
    """Return a table identity as ``catalog.namespace.name`` for messages."""

    catalog, namespace, name = identity
    return ".".join((catalog, *namespace, name))


@dataclass(frozen=True, slots=True)
class PinnedTable:
    """One source table as the snapshot found it.

    ``version`` is the pinned Delta version, or None when the table cannot be
    pinned; ``unpinned_reason`` then says why. ``table_id`` is the Delta table id
    (DESCRIBE DETAIL ``id``) at the pinned version, or None when there is none.
    """

    identity: TableIdentity
    table_identifier: str
    version: int | None
    table_id: str | None = None
    unpinned_reason: UnpinnedReason | None = None

    def __post_init__(self) -> None:
        if (self.version is None) == (self.unpinned_reason is None):
            raise ValueError(
                "a PinnedTable has either a version or an unpinned reason, not both or neither"
            )
        if self.version is not None and self.version < 0:
            raise ValueError(f"a pinned Delta version cannot be negative: {self.version}")

    @property
    def is_pinned(self) -> bool:
        """Whether the table has a pinned Delta version."""

        return self.version is not None

    @property
    def display_name(self) -> str:
        return display_identity(self.identity)


@dataclass(frozen=True, slots=True)
class FeedSource:
    """How one feed of the run uses the snapshot.

    ``upstream_feed`` names the feed of this feed's ``depends_on`` closure that
    writes the source (``CHAINED`` only). ``undeclared_writer`` names a feed of the
    run that writes the source but is not in the closure; such a source is pinned
    like an external one. The read comes before the write when the writer depends
    on this feed; otherwise the read and the write are not ordered.
    """

    feed_id: str
    source: TableIdentity
    kind: SourceKind
    upstream_feed: str | None = None
    undeclared_writer: str | None = None

    def __post_init__(self) -> None:
        if (self.kind is SourceKind.CHAINED) != (self.upstream_feed is not None):
            raise ValueError("upstream_feed is set exactly for CHAINED sources")


def _frozen[K, V](mapping: Mapping[K, V]) -> Mapping[K, V]:
    return MappingProxyType(dict(mapping))


@dataclass(frozen=True, slots=True)
class RunSnapshot:
    """The source versions of one run, and the target versions its loads committed.

    ``tables`` holds one pin per source table (keyed by identity), ``feeds`` one
    entry per feed (keyed by ``feed_meta.unique_identifier``), and ``targets`` the
    version each target's load committed (filled in after the loads with
    ``with_targets``, read by POST_LOAD). Every feed's source has an entry in
    ``tables``. The mappings are read-only.
    """

    run_id: str
    tables: Mapping[TableIdentity, PinnedTable] = field(
        default_factory=lambda: MappingProxyType({})
    )
    feeds: Mapping[str, FeedSource] = field(default_factory=lambda: MappingProxyType({}))
    targets: Mapping[TableIdentity, int] = field(default_factory=lambda: MappingProxyType({}))
    pre_load_feeds: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        object.__setattr__(self, "pre_load_feeds", frozenset(self.pre_load_feeds))
        object.__setattr__(self, "tables", _frozen(self.tables))
        object.__setattr__(self, "feeds", _frozen(self.feeds))
        object.__setattr__(self, "targets", _frozen(self.targets))
        for identity, pin in self.tables.items():
            if pin.identity != identity:
                raise ValueError(f"pin of {display_identity(pin.identity)} keyed by another table")
        for feed_id, feed in self.feeds.items():
            if feed.feed_id != feed_id:
                raise ValueError(f"feed {feed.feed_id!r} keyed as {feed_id!r}")
            source_pin = self.tables.get(feed.source)
            if source_pin is None:
                raise ValueError(
                    f"feed {feed_id!r}: source {display_identity(feed.source)} has no pin"
                )
            if feed.kind is not SourceKind.CHAINED and feed.kind is not _kind_of(source_pin):
                raise ValueError(
                    f"feed {feed_id!r} is {feed.kind} but its source pin is {_kind_of(source_pin)}"
                )

    def feed(self, feed_id: str) -> FeedSource | None:
        """Return how the feed uses the snapshot, or None when it is not in it."""

        return self.feeds.get(feed_id)

    def has_pre_load(self, feed_id: str) -> bool:
        """Whether the feed has PRE_LOAD checks (so its custom_selection is guarded)."""

        return feed_id in self.pre_load_feeds

    def source(self, feed_id: str) -> PinnedTable | None:
        """Return the pin the feed's **load** reads, or None.

        None means the load pins its own version when it starts, as it does without
        a snapshot: the feed is not in the snapshot or its source is ``CHAINED``.
        An ``UNPINNED`` source returns its pin, whose ``version`` is None (the load
        reads the latest data).
        """

        feed = self.feeds.get(feed_id)
        if feed is None or feed.kind is SourceKind.CHAINED:
            return None
        return self.tables[feed.source]

    def check_pin(self, feed_id: str) -> PinnedTable | None:
        """Return the pin the feed's **PRE_LOAD checks** read, or None when not in the snapshot.

        For a ``CHAINED`` source this is the table as it was before the run, so all of
        the feed's PRE_LOAD checks see one version; the rows its load reads later are
        only covered by POST_LOAD checks.
        """

        feed = self.feeds.get(feed_id)
        if feed is None:
            return None
        return self.tables[feed.source]

    def table(self, identity: TableIdentity) -> PinnedTable | None:
        """Return the pin of a source table, or None when the run does not read it."""

        return self.tables.get(identity)

    def target_version(self, identity: TableIdentity) -> int | None:
        """Return the version the run's load committed on a target, or None when unknown."""

        return self.targets.get(identity)

    def with_targets(self, versions: Mapping[TableIdentity, int | None]) -> RunSnapshot:
        """Return a copy with these committed target versions added.

        A None version (the load reported none) leaves the target unknown, so
        POST_LOAD reads it at its latest version. Existing entries are replaced.
        """

        targets = dict(self.targets)
        for identity, version in versions.items():
            if version is None:
                targets.pop(identity, None)
            elif version < 0:
                raise ValueError(f"a committed version cannot be negative: {version}")
            else:
                targets[identity] = version
        return replace(self, targets=targets)

    def repinned(self, pins: Iterable[PinnedTable]) -> RunSnapshot:
        """Return a copy in which these tables carry new pins (after a source moved).

        Only tables the snapshot already has can be re-pinned. A feed that is not
        ``CHAINED`` becomes ``PINNED`` or ``UNPINNED`` as its source's new pin is.
        """

        tables = dict(self.tables)
        for pin in pins:
            if pin.identity not in tables:
                raise ValueError(
                    f"{display_identity(pin.identity)} is not a source of this run snapshot"
                )
            tables[pin.identity] = pin
        feeds = {
            feed_id: feed
            if feed.kind is SourceKind.CHAINED
            else replace(feed, kind=_kind_of(tables[feed.source]))
            for feed_id, feed in self.feeds.items()
        }
        return replace(self, tables=tables, feeds=feeds)


def _kind_of(pin: PinnedTable) -> SourceKind:
    """The kind of a feed that reads this pin and is not chained."""

    return SourceKind.PINNED if pin.is_pinned else SourceKind.UNPINNED
