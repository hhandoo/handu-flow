"""What Spark's own parser and analyzer say about a query or a table read.

Everything here only reads plans; no Spark job runs. The JVM plans are reached through
py4j, which a Spark Connect session does not have: every function then returns None, and
the caller has to take its safe path.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any

from pyspark.sql import DataFrame, SparkSession

# Catalyst expressions that hold a plan of their own (a subquery).
_SUBQUERY_EXPRESSIONS = frozenset(
    {
        "ScalarSubquery",
        "Exists",
        "ListQuery",
        "LateralSubquery",
        "FunctionTableSubqueryArgumentExpression",
    }
)
# Plan leaves that read no table.
_CONSTANT_LEAVES = frozenset(
    {"LocalRelation", "OneRowRelation", "Range", "CTERelationRef", "UnionLoopRef"}
)


@dataclass(frozen=True, slots=True)
class NamedRelation:
    """A table or view name in a query's text: ``text[start:end]``."""

    start: int
    end: int


@dataclass(frozen=True, slots=True)
class DeltaRead:
    """One Delta table a plan reads."""

    table_id: str
    path: str
    #: The version the plan was analyzed with.
    version: int
    #: Whether that version is read whenever the query runs (VERSION / TIMESTAMP AS OF).
    #: Otherwise the query reads the version that is latest when it runs.
    fixed: bool


@dataclass(slots=True)
class PlanReads:
    """The tables an analyzed plan reads."""

    delta: list[DeltaRead] = field(default_factory=lambda: list[DeltaRead]())
    #: SQL texts of the views the plan goes through; None for a view without a text.
    view_texts: list[str | None] = field(default_factory=lambda: list[str | None]())
    #: Whether the plan reads anything whose version cannot be told (another format, a
    #: change feed, a cached frame, ...).
    other: bool = False


def _items(sequence: Any) -> list[Any]:
    return [sequence.apply(index) for index in range(sequence.size())]


def _class_name(value: Any) -> str:
    return str(value.getClass().getSimpleName())


def named_relations(spark: SparkSession, text: str) -> list[NamedRelation] | None:
    """The table and view names a query reads, without names that mean a CTE of the query.

    A name that already has its own ``VERSION AS OF`` / ``TIMESTAMP AS OF`` is left out.
    None when the text cannot be inspected.
    """

    found: list[NamedRelation] = []

    def expression(node: Any, visible: frozenset[str]) -> None:
        if _class_name(node) in _SUBQUERY_EXPRESSIONS:
            plan(node.plan(), visible)
        for child in _items(node.children()):
            expression(child, visible)

    def plan(node: Any, visible: frozenset[str]) -> None:
        name = _class_name(node)
        if name == "RelationTimeTravel":
            return
        if name == "UnresolvedRelation":
            parts = _items(node.multipartIdentifier())
            if len(parts) == 1 and str(parts[0]).lower() in visible:
                return
            origin = node.origin()
            # Offsets count characters (code points) of the parsed text, as Python does.
            found.append(
                NamedRelation(int(origin.startIndex().get()), int(origin.stopIndex().get()) + 1)
            )
            return
        if name == "UnresolvedWith":
            for relation in _items(node.cteRelations()):
                alias = str(relation.productElement(0)).lower()
                itself = frozenset({alias}) if node.allowRecursion() else frozenset[str]()
                plan(relation.productElement(1), visible | itself)
                visible = visible | {alias}
        for child in _items(node.children()):
            plan(child, visible)
        for child in _items(node.expressions()):
            expression(child, visible)

    try:
        session: Any = spark._jsparkSession  # pyright: ignore[reportPrivateUsage]
        plan(session.sessionState().sqlParser().parsePlan(text), frozenset())
    except Exception:  # noqa: BLE001 - None: the caller takes its safe path
        return None
    # Spark's parser can put one name into the plan twice (the operand of a simple CASE, the
    # FROM of "FROM t SELECT ... SELECT ..."); each place in the text counts once.
    return list(dict.fromkeys(found))


def _walk(root: Any) -> Iterator[Any]:
    pending = [root]
    while pending:
        node = pending.pop()
        yield node
        pending.extend(_items(node.children()))


def _location(relation: Any) -> Any | None:
    """The file index of a Delta or other file relation, else None."""

    try:
        return relation.location()
    except Exception:  # noqa: BLE001 - a relation without files
        return None


def substituted(spark: SparkSession, text: str) -> str | None:
    """``text`` with its ``${...}`` variables replaced, as ``spark.sql`` does before it parses.

    None when that is not possible although the text has one.
    """

    if "${" not in text:
        return text
    try:
        jvm: Any = spark._jvm  # pyright: ignore[reportPrivateUsage]
        own: Any = spark._jsparkSession  # pyright: ignore[reportPrivateUsage]
        sessions = jvm.org.apache.spark.sql.classic.SparkSession
        # The settings come from this thread's active session, which can be another one.
        before = sessions.getActiveSession()
        sessions.setActiveSession(own)
        try:
            if not sessions.active().equals(own):
                return None
            return str(jvm.org.apache.spark.sql.internal.VariableSubstitution().substitute(text))
        finally:
            if before.isDefined():
                sessions.setActiveSession(before.get())
            else:
                sessions.clearActiveSession()
    except Exception:  # noqa: BLE001 - None: the caller takes its safe path
        return None


def has_session_variables(spark: SparkSession) -> bool:
    """Whether the session has SQL variables (DECLARE VARIABLE), or may have some."""

    try:
        session: Any = spark._jsparkSession  # pyright: ignore[reportPrivateUsage]
        variables = session.sessionState().catalogManager().tempVariableManager()
        return not bool(variables.isEmpty())
    except Exception:  # noqa: BLE001 - the caller takes its safe path
        return True


def plan_reads(frame: DataFrame) -> PlanReads | None:
    """What ``frame``'s analyzed plan reads, subqueries and views included; None if unknown."""

    reads = PlanReads()
    try:
        java_frame: Any = frame._jdf  # pyright: ignore[reportPrivateUsage]
        analyzed = java_frame.queryExecution().analyzed()
        for root in [analyzed, *_items(analyzed.subqueriesAll().toSeq())]:
            for node in _walk(root):
                name = _class_name(node)
                if name == "View":
                    text = node.desc().viewText()
                    reads.view_texts.append(str(text.get()) if text.isDefined() else None)
                if node.children().size() or name in _CONSTANT_LEAVES:
                    continue
                location = _location(node.relation()) if name == "LogicalRelation" else None
                if location is None or _class_name(location) != "TahoeLogFileIndex":
                    reads.other = True
                else:
                    snapshot = location.snapshotAtAnalysis()
                    reads.delta.append(
                        DeltaRead(
                            table_id=str(snapshot.metadata().id()),
                            path=str(location.path().toString()),
                            version=int(snapshot.version()),
                            fixed=bool(location.isTimeTravelQuery()),
                        )
                    )
    except Exception:  # noqa: BLE001 - None: the caller takes its safe path
        return None
    return reads


def partition_columns(frame: DataFrame) -> list[str] | None:
    """The partition columns of the one Delta table ``frame`` reads; None if unknown."""

    try:
        java_frame: Any = frame._jdf  # pyright: ignore[reportPrivateUsage]
        leaves = _items(java_frame.queryExecution().analyzed().collectLeaves().toSeq())
        if len(leaves) != 1:
            return None
        return [str(name) for name in leaves[0].relation().partitionSchema().fieldNames()]
    except Exception:  # noqa: BLE001 - None: the caller takes its safe path
        return None


def file_folders(frame: DataFrame) -> list[str]:
    """The folders of the files ``frame`` reads outside Delta tables, through views as well."""

    found: list[str] = []
    try:
        java_frame: Any = frame._jdf  # pyright: ignore[reportPrivateUsage]
        analyzed = java_frame.queryExecution().analyzed()
        for root in [analyzed, *_items(analyzed.subqueriesAll().toSeq())]:
            for node in _walk(root):
                if _class_name(node) != "LogicalRelation":
                    continue
                location = _location(node.relation())
                if location is None or _class_name(location) == "TahoeLogFileIndex":
                    continue
                found += [str(path.toString()) for path in _items(location.rootPaths())]
    except Exception:  # noqa: BLE001 - unknown: only tables a user cached need the folders
        return []
    return list(dict.fromkeys(found))
