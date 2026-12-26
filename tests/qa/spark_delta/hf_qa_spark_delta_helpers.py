"""Helpers for the spark_delta QA area (Delta / Spark integration internals).

Everything here is an independent oracle or a test rig: Delta history and the
_delta_log JSON are read directly, row hashes are recomputed with hashlib, and
loads between arbitrary tables are run through the public strategy registry.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from hf_qa_helpers import World
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType

from handuflow.data_flow_manager.dataclass.enforce_schema import EnforceSchema
from handuflow.data_flow_manager.dataclass.feed_meta import FeedMeta
from handuflow.data_flow_manager.dataclass.feed_specs import FeedSpecs
from handuflow.data_flow_manager.dataclass.load_manifest import LoadManifest
from handuflow.data_flow_manager.dataclass.load_result import LoadResult
from handuflow.data_flow_manager.dataclass.schema_field import SchemaField
from handuflow.data_flow_manager.load_strategy import STRATEGIES
from handuflow.dataclasses.address import Address

VACUUM_OPS = {"VACUUM START", "VACUUM END"}
DATA_OPS = {
    "WRITE",
    "MERGE",
    "CREATE TABLE AS SELECT",
    "CREATE OR REPLACE TABLE AS SELECT",
    "REPLACE TABLE AS SELECT",
    "CREATE TABLE",
}


# ------------------------------------------------------------------ history


def history(spark: SparkSession, table: str) -> list[dict[str, Any]]:
    rows = (
        spark.sql(f"DESCRIBE HISTORY {table}")
        .select("version", "operation", "operationParameters", "operationMetrics")
        .collect()
    )
    return sorted((r.asDict(recursive=True) for r in rows), key=lambda r: r["version"])


def commits_after(spark: SparkSession, table: str, version: int) -> list[dict[str, Any]]:
    return [h for h in history(spark, table) if h["version"] > version]


def ops(entries: Sequence[dict[str, Any]]) -> list[str]:
    return [e["operation"] for e in entries]


def non_vacuum(entries: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    return [e for e in entries if e["operation"] not in VACUUM_OPS]


def table_location(spark: SparkSession, table: str) -> Path:
    location = spark.sql(f"DESCRIBE DETAIL {table}").first()["location"]
    return Path(urlparse(location).path)


def commit_actions(spark: SparkSession, table: str, version: int) -> list[dict[str, Any]]:
    """The actions of one commit, read from the _delta_log JSON file itself."""

    path = table_location(spark, table) / "_delta_log" / f"{version:020d}.json"
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def commit_configuration(spark: SparkSession, table: str, version: int) -> dict[str, str] | None:
    """The metaData.configuration written by one commit (None if it wrote no metaData)."""

    for action in commit_actions(spark, table, version):
        if "metaData" in action:
            return dict(action["metaData"].get("configuration") or {})
    return None


def detail(spark: SparkSession, table: str) -> dict[str, Any]:
    return spark.sql(f"DESCRIBE DETAIL {table}").first().asDict(recursive=True)


def change_feed(spark: SparkSession, table: str, start: int, end: int) -> list[dict[str, Any]]:
    location = str(table_location(spark, table))
    frame = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", start)
        .option("endingVersion", end)
        .load(location)
    )
    return [r.asDict(recursive=True) for r in frame.collect()]


# ------------------------------------------------------------------ row hash


def python_row_hash(row: dict[str, Any], columns: Sequence[str]) -> str:
    """SHA-256 of to_json(struct(sorted business columns)), recomputed in Python.

    Only for simple types (int, str, bool): Spark's to_json omits null fields and
    writes compact JSON, which json.dumps(separators=(',', ':')) reproduces.
    """

    payload = {name: row[name] for name in sorted(columns) if row[name] is not None}
    text = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# ------------------------------------------------------------------ loads


def address(namespace: str, name: str) -> Address:
    return Address(None, (namespace,), name, "delta")


def enforce(fields: Sequence[tuple[str, str]]) -> EnforceSchema:
    return EnforceSchema(
        type="struct",
        fields=[SchemaField(name=n, type=t, nullable=True, metadata={}) for n, t in fields],
    )


def load_between(
    world: World,
    load_type: str,
    source: tuple[str, str],
    target: tuple[str, str],
    *,
    feed_id: str = "feed",
    run_id: str = "qa-run",
    vacuum_hours: int = 168,
    **feed_specs: Any,
) -> LoadResult:
    """Run one strategy between arbitrary tables (chained feeds)."""

    if "primary_key" not in feed_specs and not feed_specs.get("composite_key"):
        feed_specs["primary_key"] = "id"
    manifest = LoadManifest(
        feed_meta=FeedMeta(unique_identifier=feed_id, vacuum_hours=vacuum_hours),
        source_address=address(*source),
        target_address=address(*target),
        load_type=load_type,
        feed_specs=FeedSpecs(**feed_specs),
    )
    return STRATEGIES[load_type](manifest, world.context(run_id)).execute()


# ------------------------------------------------------------------ gate


class FileGate:
    """A cross-process gate for a Python UDF running in a Spark Python worker.

    The first row evaluated by the UDF creates ``ready`` and then waits until the
    test creates ``go``. The executor process cannot share a threading.Event with
    the driver, so the files are the synchronisation primitive; the wait is a
    condition wait with a hard timeout, not a timing assumption.
    """

    def __init__(self, root: Path) -> None:
        root.mkdir(parents=True, exist_ok=True)
        self.ready = str(root / "ready")
        self.go = str(root / "go")
        self.claim = str(root / "claim")

    def column(self) -> Any:
        ready, go, claim = self.ready, self.go, self.claim

        def gate(_: Any) -> bool:
            import os as _os
            import time as _time

            if _os.path.exists(go):
                return True
            try:
                fd = _os.open(claim, _os.O_CREAT | _os.O_EXCL | _os.O_WRONLY)
                _os.close(fd)
                first = True
            except FileExistsError:
                first = False
            if first:
                with open(ready, "w", encoding="utf-8") as handle:
                    handle.write("1")
            deadline = _time.monotonic() + 240
            while not _os.path.exists(go):
                if _time.monotonic() > deadline:
                    raise TimeoutError("FileGate: go was never opened")
                _time.sleep(0.02)
            return True

        return F.udf(gate, BooleanType())

    def wrap(self, frame: DataFrame) -> DataFrame:
        first = frame.columns[0]
        return frame.where(self.column()(F.col(f"`{first}`")))

    def wait_ready(self, timeout: float = 240) -> None:
        deadline = time.monotonic() + timeout
        while not os.path.exists(self.ready):
            if time.monotonic() > deadline:
                raise TimeoutError("FileGate: the UDF never reached the gate")
            time.sleep(0.02)

    def open(self) -> None:
        Path(self.go).write_text("1", encoding="utf-8")


# ------------------------------------------------------------------ jobs


@contextmanager
def count_jobs(spark: SparkSession, group: str) -> Iterator[dict[str, int]]:
    """Count the Spark jobs started in this thread while the block runs (job group)."""

    sc = spark.sparkContext
    out: dict[str, int] = {}
    sc.setJobGroup(group, f"QA job counter {group}", False)
    try:
        yield out
    finally:
        # statusTracker is fed asynchronously by the listener bus: drain it first, or
        # the last jobs of the block may not be registered yet on a loaded machine.
        sc._jsc.sc().listenerBus().waitUntilEmpty(120000)  # type: ignore[union-attr]
        out["jobs"] = len(sc.statusTracker().getJobIdsForGroup(group))
        sc.setLocalProperty("spark.jobGroup.id", None)  # type: ignore[arg-type]
        sc.setLocalProperty("spark.job.description", None)  # type: ignore[arg-type]


def staging_table(world: World, target: str = "tgt") -> str:
    """The staging table of a World target, as the staging layer names it.

    The name uses Address.namespace_str (the namespace plus a hash suffix), so it is
    derived through the staging layer configuration rather than re-implemented.
    """

    target_address = address(world.target_db, target)
    return world.context().staging_layer.get_table_identifier(
        target_address.namespace_str, target_address.name
    )
