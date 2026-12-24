"""Fault injection, rigs and an independent oracle for the failure QA area (tests/qa/failure).

Faults
------
- ``Injected``: the exception an in-process fault raises from a monkeypatched handu-flow
  method or Spark call (``pytest.MonkeyPatch.context()`` removes the patch afterwards).
- ``TaskFault``: a real failure *inside a Spark task*. ``wrap(frame)`` adds a filter whose
  Python UDF reads a marker file: with no marker it lets every row through; when armed it
  raises ``RuntimeError`` or ``OSError(ENOSPC)`` (or, in a child process, SIGKILLs the
  driver and its JVM). The write job that evaluates the frame then fails half way, the way
  an executor failure or a full disk does.

Oracle
------
Expected rows come from the source read with Delta time travel and plain Python. The row
hash is recomputed with ``hashlib`` over the documented form (docs/load-types.md,
"Metadata columns": SHA-256 of ``to_json`` of the business columns in sorted column-name
order, null fields left out). Nothing here calls handu-flow's hashing, change-set or merge
code to build an expected result.
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import signal
from collections import Counter
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from hf_qa_helpers import (
    World,
    assert_same_rows,
    change_free_lease_versions,
    check_scd2_invariants,
    latest_version,
    snapshot,
    table_property,
    table_rows,
)
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType

from handuflow.data_flow_manager.dataclass.feed_meta import FeedMeta
from handuflow.data_flow_manager.dataclass.feed_specs import FeedSpecs
from handuflow.data_flow_manager.dataclass.load_manifest import LoadManifest
from handuflow.data_flow_manager.dataclass.load_result import LoadResult
from handuflow.data_flow_manager.load_strategy import STRATEGIES
from handuflow.data_flow_manager.load_strategy.base import LoadStrategy
from handuflow.dataclasses.address import Address

SCHEMA = "id INT, name STRING, qty INT"
BUSINESS = ["id", "name", "qty"]
KEY = ["id"]
BASE_ROWS = [(i, f"n{i}", i * 10) for i in range(1, 9)]
LOAD_TYPES = ("FULL_LOAD", "APPEND_LOAD", "INCREMENTAL_CDC", "SCD_TYPE_2")
KEYED = ("INCREMENTAL_CDC", "SCD_TYPE_2")

SOURCE_VERSION = "handuflow.sourceVersion"
LOAD_TYPE = "handuflow.loadType"
SOURCE_TABLE_ID = "handuflow.sourceTableId"

# Operations a load may add to the target's history after its data commit (step 7 and 8).
PROGRESS_OPS = {"SET TBLPROPERTIES"}
MAINTENANCE_OPS = {"VACUUM START", "VACUUM END", "OPTIMIZE"}

INITIAL_RUN = "qa-initial"
FAILED_RUN = "qa-failed"
RETRY_RUN = "qa-retry"


class Injected(RuntimeError):
    """The exception raised by an in-process fault (a monkeypatched method or Spark call)."""


# ------------------------------------------------------------------------- task faults


def _gate_udf(marker: str) -> Any:
    def gate(_value: Any) -> bool:
        import errno as _errno
        import os as _os
        import signal as _signal

        try:
            with open(marker, encoding="utf-8") as handle:
                spec = handle.read().strip()
        except FileNotFoundError:
            return True
        if spec.startswith("kill:"):
            _, jvm_pid, driver_pid = spec.split(":")
            _os.kill(int(driver_pid), _signal.SIGKILL)
            _os.kill(int(jvm_pid), _signal.SIGKILL)
            _os._exit(9)
        if spec == "enospc":
            raise OSError(_errno.ENOSPC, "No space left on device (QA injected task fault)")
        raise RuntimeError("QA injected task failure")

    return F.udf(gate, BooleanType()).asNondeterministic()


class TaskFault:
    """A failure inside a Spark task of whatever job evaluates a wrapped frame."""

    MESSAGE = "QA injected task failure"
    ENOSPC_MESSAGE = "No space left on device (QA injected task fault)"

    def __init__(self, marker: Path) -> None:
        self.marker = marker
        self._udf = _gate_udf(str(marker))
        self.disarm()

    def wrap(self, frame: DataFrame) -> DataFrame:
        return frame.where(self._udf(F.col(f"`{frame.columns[0]}`")))

    def arm(self, kind: str = "error") -> None:
        self.marker.write_text(kind, encoding="utf-8")

    def arm_kill(self, jvm_pid: int, driver_pid: int) -> None:
        self.marker.write_text(f"kill:{jvm_pid}:{driver_pid}", encoding="utf-8")

    def disarm(self) -> None:
        if self.marker.exists():
            self.marker.unlink()


# ---------------------------------------------------------------- in-process faults
#
# Each installer patches the exact handu-flow method (or the Spark call it makes) on the
# shared base class, so it applies to every load type. Use them inside
# ``pytest.MonkeyPatch.context()`` so the fault is gone before the retry.


def fault_before_staging(mp: pytest.MonkeyPatch) -> None:
    """Step 5 never starts: creating the staging namespace fails."""

    def boom(self: LoadStrategy) -> str:
        raise Injected("QA injected failure before the staging table is created")

    mp.setattr(LoadStrategy, "_build_staging_layer", boom)


def fault_during_staging_write(mp: pytest.MonkeyPatch, fault: TaskFault) -> None:
    """Step 5 fails half way: the staging write job hits ENOSPC in a task."""

    original = LoadStrategy._write_staging

    def write(self: LoadStrategy, frame: DataFrame) -> DataFrame:
        fault.arm("enospc")
        return original(self, fault.wrap(frame))

    mp.setattr(LoadStrategy, "_write_staging", write)


def fault_after_staging(mp: pytest.MonkeyPatch) -> None:
    """Step 5 completed; the run stops before step 6 touches the target."""

    def boom(self: LoadStrategy) -> Address:
        raise Injected("QA injected failure after the staging table was written")

    mp.setattr(LoadStrategy, "_target_prep", boom)


def fault_during_target_write(mp: pytest.MonkeyPatch, fault: TaskFault) -> None:
    """Step 6 fails half way: a task of the overwrite / append / MERGE / create job fails."""

    original_write = LoadStrategy._write_staging
    original_prep = LoadStrategy._target_prep

    def write(self: LoadStrategy, frame: DataFrame) -> DataFrame:
        return fault.wrap(original_write(self, frame))

    def prep(self: LoadStrategy) -> Address:
        fault.arm("error")
        return original_prep(self)

    mp.setattr(LoadStrategy, "_write_staging", write)
    mp.setattr(LoadStrategy, "_target_prep", prep)


class SqlSpy:
    """Wraps ``spark.sql`` of one session: records statements; can fail matching ones."""

    def __init__(self, spark: SparkSession) -> None:
        self.spark = spark
        self.original = spark.sql
        self.statements: list[str] = []
        self.fail_when: Callable[[str], bool] | None = None
        self.failures = 0

    def __call__(self, sqlQuery: str, *args: Any, **kwargs: Any) -> DataFrame:  # noqa: N803
        self.statements.append(sqlQuery)
        if self.fail_when is not None and self.fail_when(sqlQuery):
            self.failures += 1
            raise Injected(f"QA injected failure of: {sqlQuery.split()[0]} ...")
        return self.original(sqlQuery, *args, **kwargs)

    def install(self, mp: pytest.MonkeyPatch) -> SqlSpy:
        mp.setattr(self.spark, "sql", self)
        return self

    def matching(self, prefix: str) -> list[str]:
        return [s for s in self.statements if s.lstrip().upper().startswith(prefix)]


def _names(statement: str, target: str) -> bool:
    """Whether ``statement`` names ``target`` (db.table), with or without backticks."""

    return f" {target} " in f" {statement.replace('`', '')} "


def is_progress_alter(target: str) -> Callable[[str], bool]:
    return lambda s: (
        s.lstrip().upper().startswith("ALTER TABLE") and _names(s, target) and SOURCE_VERSION in s
    )


def is_vacuum(target: str) -> Callable[[str], bool]:
    return lambda s: s.lstrip().upper().startswith("VACUUM") and _names(s, target)


# ------------------------------------------------------------------------------ oracle


def independent_row_hash(row: dict[str, Any], columns: Sequence[str]) -> str:
    """SHA-256 of to_json(struct(sorted business columns)) with nulls left out (int/str only)."""

    document = {name: row[name] for name in sorted(columns) if row[name] is not None}
    text = json.dumps(document, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def assert_row_hashes(rows: list[dict[str, Any]], columns: Sequence[str], label: str) -> None:
    wrong = [r for r in rows if r["__x_row_hash"] != independent_row_hash(r, columns)]
    assert not wrong, f"{label}: {len(wrong)} rows whose __x_row_hash is not the documented hash"


def history(spark: SparkSession, table: str) -> list[tuple[int, str]]:
    """(version, operation) of every commit except the change-free lease commits
    (checked to change nothing by ``change_free_lease_versions``)."""

    lease = change_free_lease_versions(spark, table)
    rows = spark.sql(f"DESCRIBE HISTORY {table}").select("version", "operation").collect()
    return sorted(
        (int(r["version"]), str(r["operation"])) for r in rows if int(r["version"]) not in lease
    )


def ops_after(spark: SparkSession, table: str, version: int) -> list[str]:
    return [op for v, op in history(spark, table) if v > version]


def data_ops(ops: Sequence[str]) -> list[str]:
    return [op for op in ops if op not in PROGRESS_OPS | MAINTENANCE_OPS]


def change_feed_rows(spark: SparkSession, table: str, start: int, end: int) -> int:
    """Rows of the source's change feed for versions start..end (plain Delta SQL)."""

    return int(
        spark.sql(f"SELECT count(*) AS n FROM table_changes('{table}', {start}, {end})").first()[
            "n"
        ]
    )


def scd2_epochs(rows: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
    """SCD2 rows as (business..., is_current, is_deleted, from_epoch, to_epoch).

    The epochs number the distinct load times in order (0 = the first load), so an
    expected history can be written without knowing the wall-clock load times.
    """

    times = sorted(
        {r["__x_valid_from"] for r in rows} | {r["__x_valid_to"] for r in rows if r["__x_valid_to"]}
    )
    index = {t: i for i, t in enumerate(times)}
    return [
        (
            *(r[c] for c in BUSINESS),
            bool(r["__x_is_current"]),
            bool(r["__x_is_deleted"]),
            index[r["__x_valid_from"]],
            None if r["__x_valid_to"] is None else index[r["__x_valid_to"]],
        )
        for r in rows
    ]


def expected_scd2_history(
    loads: Sequence[list[dict[str, Any]]],
) -> list[tuple[Any, ...]]:
    """The SCD2 history after one load per source snapshot in ``loads`` (load i = epoch i)."""

    def values(row: dict[str, Any]) -> tuple[Any, ...]:
        return tuple(row[c] for c in BUSINESS)

    closed: list[tuple[Any, ...]] = []
    current: dict[Any, tuple[tuple[Any, ...], int]] = {}
    for epoch, rows in enumerate(loads):
        state = {r["id"]: values(r) for r in rows}
        for key, (vals, since) in list(current.items()):
            if key not in state:
                closed.append((*vals, False, True, since, epoch))
                del current[key]
            elif state[key] != vals:
                closed.append((*vals, False, False, since, epoch))
                current[key] = (state[key], epoch)
        for key, vals in state.items():
            if key not in current:
                current[key] = (vals, epoch)
    return closed + [(*vals, True, False, since, None) for vals, since in current.values()]


def assert_multiset(expected: Sequence[Any], actual: Sequence[Any], label: str) -> None:
    e, a = Counter(expected), Counter(actual)
    assert e == a, (
        f"{label}: missing {list((e - a).items())[:10]}, unexpected {list((a - e).items())[:10]}"
    )


# -------------------------------------------------------------------------------- rig


@dataclass
class TargetState:
    version: int
    ops: list[tuple[int, str]]
    source_version: str | None
    load_type: str | None
    rows: list[dict[str, Any]]
    staging_exists: bool
    staging_rows: list[dict[str, Any]]


@dataclass
class Rig:
    """One feed of one load type on a fresh World: source, initial load, changes, oracle."""

    world: World
    load_type: str
    specs: dict[str, Any] = field(default_factory=dict)
    initial_version: int = -1
    change_versions: dict[int, int] = field(default_factory=dict)
    initial_rows: list[dict[str, Any]] = field(default_factory=list)

    @property
    def spark(self) -> SparkSession:
        return self.world.spark

    @property
    def src(self) -> str:
        return self.world.src()

    @property
    def tgt(self) -> str:
        return self.world.tgt()

    @property
    def staging(self) -> str:
        context = self.world.context()
        address = Address(None, (self.world.target_db,), "tgt", "delta")
        return context.staging_layer.get_table_identifier(address.namespace_str, address.name)

    def load(self, run_id: str) -> LoadResult:
        return self.world.load(self.load_type, run_id=run_id, **self.specs)

    def setup(self) -> LoadResult:
        """Create the source and do the initial load; returns its LoadResult."""

        self.world.create_source(SCHEMA, BASE_ROWS)
        self.initial_version = latest_version(self.spark, self.src)
        self.initial_rows = snapshot(self.spark, self.src, self.initial_version)
        result = self.load(INITIAL_RUN)
        assert result.success and result.source_version == self.initial_version, result
        return result

    def change(self) -> int:
        """Commit this load type's changes to the source; returns the new source version V.

        Each key changes at most once, so the change set is known from the snapshots.
        APPEND_LOAD sources only grow (the documented use), so its oracle is snapshot V.
        """

        src = self.src
        if self.load_type == "APPEND_LOAD":
            steps: list[tuple[list[int], Callable[[], None]]] = [
                (
                    [20, 21, 22],
                    lambda: self.world.insert(
                        SCHEMA, [(20, "n20", 200), (21, "n21", 210), (22, None, 220)]
                    ),
                ),
                ([23], lambda: self.world.insert(SCHEMA, [(23, "n23", 230)])),
            ]
        else:
            # One commit with an update, a delete, an insert and a second update; then a
            # second commit with one more update.
            merge = (
                f"MERGE INTO {src} t USING (SELECT * FROM VALUES (1, 'u1', 10, 'U'), "
                "(2, NULL, NULL, 'D'), (3, 'n3', 333, 'U'), (20, 'n20', 200, 'I') "
                "AS s(id, name, qty, op)) s ON t.id = s.id "
                "WHEN MATCHED AND s.op = 'D' THEN DELETE "
                "WHEN MATCHED THEN UPDATE SET name = s.name, qty = s.qty "
                "WHEN NOT MATCHED THEN INSERT (id, name, qty) VALUES (s.id, s.name, s.qty)"
            )
            steps = [
                ([1, 2, 3, 20], lambda: self.world.sql(merge)),
                ([4], lambda: self.world.sql(f"UPDATE {src} SET name = NULL WHERE id = 4")),
            ]
        for keys, step in steps:
            step()
            version = latest_version(self.spark, src)
            for key in keys:
                self.change_versions[key] = version
        return latest_version(self.spark, src)

    def state(self) -> TargetState:
        spark = self.spark
        staging_exists = spark.catalog.tableExists(self.staging.replace("`", ""))
        return TargetState(
            version=latest_version(spark, self.tgt),
            ops=history(spark, self.tgt),
            source_version=table_property(spark, self.tgt, SOURCE_VERSION),
            load_type=table_property(spark, self.tgt, LOAD_TYPE),
            rows=table_rows(spark, self.tgt),
            staging_exists=staging_exists,
            staging_rows=table_rows(spark, self.staging) if staging_exists else [],
        )

    # oracle ------------------------------------------------------------------
    def expected_change_keys(self, version: int) -> tuple[set[int], set[int]]:
        """(upsert keys, delete keys) between the initial snapshot and snapshot ``version``."""

        before = {r["id"]: tuple(r[c] for c in BUSINESS) for r in self.initial_rows}
        after = {
            r["id"]: tuple(r[c] for c in BUSINESS) for r in snapshot(self.spark, self.src, version)
        }
        upserts = {k for k, v in after.items() if before.get(k) != v}
        deletes = set(before) - set(after)
        return upserts, deletes

    def assert_target_matches(self, version: int, label: str) -> None:
        """The target equals the oracle for one successful incremental load reaching ``version``."""

        spark = self.spark
        expected = snapshot(spark, self.src, version)
        rows = table_rows(spark, self.tgt)
        assert rows, f"{label}: the target is empty"
        assert_row_hashes(rows, BUSINESS, label)
        assert {r["__x_load_type"] for r in rows} == {self.load_type}, label
        if self.load_type == "SCD_TYPE_2":
            current = [r for r in rows if r["__x_is_current"]]
            assert_same_rows(expected, current, BUSINESS, label=f"{label} (current rows)")
            assert not check_scd2_invariants(rows, KEY), check_scd2_invariants(rows, KEY)
            assert_multiset(
                expected_scd2_history([self.initial_rows, expected]),
                scd2_epochs(rows),
                f"{label} (SCD2 history)",
            )
        else:
            assert_same_rows(expected, rows, BUSINESS, label=label)
        if self.load_type in KEYED:
            keys = Counter(r["id"] for r in rows if r.get("__x_is_current", True))
            assert max(keys.values()) == 1, f"{label}: duplicate current keys {keys}"
        self._assert_source_versions(rows, version, label)

    def _assert_source_versions(self, rows: list[dict[str, Any]], version: int, label: str) -> None:
        """__x_source_version: V for FULL_LOAD; otherwise the commit a row came from."""

        for row in rows:
            if self.load_type == "FULL_LOAD":
                expected = version
            elif self.load_type == "SCD_TYPE_2" and not row["__x_is_current"]:
                expected = self.initial_version
            else:
                expected = self.change_versions.get(row["id"], self.initial_version)
            assert row["__x_source_version"] == expected, (
                f"{label}: row {row['id']} has __x_source_version {row['__x_source_version']}, "
                f"expected {expected}"
            )

    def expected_counts(self, version: int) -> tuple[int, int, int, int, int]:
        """(read, inserted, updated, deleted, written) of one successful load reaching V."""

        upserts, deletes = self.expected_change_keys(version)
        before = {r["id"] for r in self.initial_rows}
        new_keys = {k for k in upserts if k not in before}
        changed = upserts - new_keys
        read = change_feed_rows(self.spark, self.src, self.initial_version + 1, version)
        if self.load_type == "FULL_LOAD":
            n = len(snapshot(self.spark, self.src, version))
            return n, n, 0, 0, n
        if self.load_type == "APPEND_LOAD":
            return read, len(new_keys), 0, 0, len(new_keys)
        if self.load_type == "INCREMENTAL_CDC":
            return read, len(new_keys), len(changed), len(deletes), len(new_keys) + len(changed)
        inserted = len(new_keys) + len(changed)
        return read, inserted, len(changed), len(deletes), inserted + len(changed)


def counts(result: LoadResult) -> tuple[int, int, int, int, int]:
    return (
        result.records_read,
        result.records_inserted,
        result.records_updated,
        result.records_deleted,
        result.records_written,
    )


def exception_chain(error: BaseException | None) -> Iterator[BaseException]:
    seen: set[int] = set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        yield error
        error = error.__cause__ or error.__context__


def chain_text(error: BaseException) -> str:
    return "\n".join(f"{type(e).__name__}: {e}" for e in exception_chain(error))


# ------------------------------------------------------------------------ manifests


def manifest_with_target_format(
    world: World, load_type: str, target_format: str, **feed_specs: Any
) -> LoadManifest:
    """A manifest like World.manifest but with the given target ``format`` string."""

    feed_specs.setdefault("primary_key", "id")
    return LoadManifest(
        feed_meta=FeedMeta(unique_identifier="feed", vacuum_hours=168),
        source_address=Address(None, (world.source_db,), "src", "delta"),
        target_address=Address(None, (world.target_db,), "tgt", target_format),
        load_type=load_type,
        feed_specs=FeedSpecs(**feed_specs),
    )


def run_manifest(world: World, manifest: LoadManifest, run_id: str) -> LoadResult:
    return STRATEGIES[manifest.load_type](manifest, world.context(run_id)).execute()


def outcome(call: Callable[[], Any]) -> Any:
    """The return value of ``call``, or the exception it raised (so a test can inspect both)."""

    try:
        return call()
    except Exception as error:  # noqa: BLE001 - the test asserts on the outcome
        return error


# --------------------------------------------------------------------- filesystem


def table_location(spark: SparkSession, table: str) -> Path:
    location = spark.sql(f"DESCRIBE DETAIL {table}").first()["location"]
    return Path(location.replace("file://", "").replace("file:", ""))


@contextmanager
def immutable(path: Path) -> Iterator[None]:
    """Make a directory refuse new and removed entries for the duration.

    As root, permission bits are not enforced, so ``chattr +i`` is used (nothing can be
    created or removed in the directory, even by root). As a normal user, ``chattr``
    needs a capability the user lacks, but permission bits are enforced, so removing
    the write bits has the same effect on the process under test.
    """

    import stat
    import subprocess

    if os.geteuid() == 0:
        subprocess.run(["chattr", "+i", str(path)], check=True)
        try:
            yield
        finally:
            subprocess.run(["chattr", "-i", str(path)], check=True)
        return
    mode = stat.S_IMODE(path.stat().st_mode)
    path.chmod(mode & ~(stat.S_IWUSR | stat.S_IWGRP | stat.S_IWOTH))
    try:
        yield
    finally:
        path.chmod(mode)


def enospc() -> OSError:
    return OSError(errno.ENOSPC, os.strerror(errno.ENOSPC))


__all__ = [
    "BASE_ROWS",
    "BUSINESS",
    "FAILED_RUN",
    "INITIAL_RUN",
    "Injected",
    "KEY",
    "KEYED",
    "LOAD_TYPES",
    "RETRY_RUN",
    "Rig",
    "SCHEMA",
    "SqlSpy",
    "TaskFault",
    "signal",
]
