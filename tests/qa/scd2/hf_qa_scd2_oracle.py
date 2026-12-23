"""Independent SCD_TYPE_2 oracle for the QA area ``scd2`` (tests/qa/scd2).

Nothing here calls handu-flow's hashing, change-set reduction or MERGE code to build an
expected result. Expected results come from:

- source snapshots read with Delta time travel (``hf_qa_helpers.snapshot``);
- the source's change feed and history read with plain Spark SQL (``table_changes``,
  ``DESCRIBE HISTORY``) for ``records_read`` and ``__x_source_version``;
- a plain-Python SCD2 model that applies the rules of docs/load-types.md
  ("Loading the target from staging" > "SCD_TYPE_2") snapshot by snapshot;
- a Python ``hashlib`` re-statement of the documented ``__x_row_hash``
  ("Metadata columns": SHA-256 of the business columns in sorted column-name order,
  serialized with ``to_json``, null fields left out).

The only handu-flow object touched besides running a load is the module-level
``load_timestamp`` function, which is wrapped (spy) to learn the load time each load
used, or replaced to simulate a skewed driver clock (candidate C34).
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, MutableMapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import pytest
from hf_qa_helpers import (
    World,
    check_scd2_invariants,
    latest_version,
    normalize,
    snapshot,
    table_property,
    table_rows,
)

import handuflow.data_flow_manager.load_strategy.incremental as incremental_module

LOAD_TYPE = "SCD_TYPE_2"
VALID_FROM = "__x_valid_from"
VALID_TO = "__x_valid_to"
IS_CURRENT = "__x_is_current"
IS_DELETED = "__x_is_deleted"
SCD_COLUMNS = (VALID_FROM, VALID_TO, IS_CURRENT, IS_DELETED)
RUN_ID = "__x_run_id"
ROW_HASH = "__x_row_hash"
LOAD_TYPE_COLUMN = "__x_load_type"
INGESTION_DATE = "__x_ingestion_date"
SOURCE_VERSION = "__x_source_version"
METADATA_COLUMNS = (RUN_ID, ROW_HASH, LOAD_TYPE_COLUMN, INGESTION_DATE, SOURCE_VERSION)
#: Columns of a version that change once, when the version is closed.
CLOSING_COLUMNS = (VALID_TO, IS_CURRENT, IS_DELETED)
#: Delta operations a load's maintenance step may add (docs: step 8).
MAINTENANCE_OPERATIONS = frozenset({"VACUUM START", "VACUUM END", "OPTIMIZE"})
EXPECTED_TYPES = {
    VALID_FROM: "timestamp",
    VALID_TO: "timestamp",
    IS_CURRENT: "boolean",
    IS_DELETED: "boolean",
    RUN_ID: "string",
    ROW_HASH: "string",
    LOAD_TYPE_COLUMN: "string",
    INGESTION_DATE: "timestamp",
    SOURCE_VERSION: "bigint",
}

# Error codes as documented in docs/load-types.md "Error codes".
SOURCE_VERSION_REGRESSED = "HF-LOAD-010"
CHANGE_FEED_UNAVAILABLE = "HF-LOAD-012"
KEY_COLUMN_MISSING = "HF-LOAD-016"
NULL_KEY = "HF-LOAD-017"
DUPLICATE_KEY = "HF-LOAD-018"
SCHEMA_CHANGE_INCOMPATIBLE = "HF-LOAD-019"


# ------------------------------------------------------------------------------ values


def utc(value: Any) -> Any:
    """Datetimes as aware UTC (Spark returns naive local time); other values unchanged."""

    if isinstance(value, dt.datetime):
        return value.astimezone(dt.UTC)
    return value


def canon(row: dict[str, Any]) -> dict[str, Any]:
    return {name: utc(value) for name, value in row.items()}


def is_business(name: str) -> bool:
    return not name.startswith("__x_")


def doc_row_hash(row: dict[str, Any], columns: Iterable[str]) -> str:
    """docs/load-types.md "Metadata columns", re-stated with hashlib.

    SHA-256 (hex) of ``to_json`` over the business columns in sorted column-name order;
    ``to_json`` leaves null fields out. Only simple types are supported (INT, BIGINT,
    BOOLEAN, STRING of printable characters), whose JSON form is unambiguous.
    """

    payload: dict[str, Any] = {}
    for name in sorted(columns):
        value = row.get(name)
        if value is None:
            continue
        if isinstance(value, str):
            if any(ord(ch) < 0x20 for ch in value):
                raise TypeError("doc_row_hash: control characters are not supported")
        elif not isinstance(value, (bool, int)):
            raise TypeError(f"doc_row_hash: unsupported type {type(value).__name__}")
        payload[name] = value
    text = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# ------------------------------------------------------------------------------ model


@dataclass
class Version:
    """One expected version of a key in the SCD2 target."""

    key: tuple[Any, ...]
    values: dict[str, Any]
    row_hash: str
    valid_from: dt.datetime
    run_id: str
    valid_to: dt.datetime | None = None
    is_current: bool = True
    is_deleted: bool = False


@dataclass
class Counts:
    inserted: int = 0
    updated: int = 0
    deleted: int = 0

    @property
    def written(self) -> int:
        return self.inserted + self.updated

    def as_tuple(self) -> tuple[int, int, int, int]:
        return (self.inserted, self.updated, self.deleted, self.written)


class Scd2Model:
    """The expected SCD2 target, built from the source snapshot each load pinned.

    docs/load-types.md "SCD_TYPE_2": an upsert for a key without a current row inserts
    a new current version; an upsert whose hash differs from the current row closes it
    and inserts a new version; the same hash does nothing; a delete closes the current
    version and marks it deleted. "History has one version per key per load. Several
    changes to a key between two runs become a single new version." So, for the keys a
    load's change set touches, the result is decided by the snapshot at the pinned
    version ``V``: a touched key present at ``V`` is an upsert with its values at ``V``,
    a touched key absent at ``V`` is a delete. Untouched keys do not change.

    ``touched`` is the set of keys in the change set: every key of the change feed for
    ``L+1 .. V`` (incremental), or the keys whose documented hash differs between the
    snapshot at ``V`` and the current versions (snapshot comparison), or every key
    (initial load).
    Hashes are compared with ``doc_row_hash`` over the snapshot's columns, as the
    documented ``__x_row_hash`` is.
    """

    def __init__(self, key: Sequence[str]) -> None:
        self.key = list(key)
        self.versions: list[Version] = []
        self.columns: list[str] = []

    def current(self) -> dict[tuple[Any, ...], Version]:
        return {v.key: v for v in self.versions if v.is_current}

    def keyed(self, rows: list[dict[str, Any]], columns: Sequence[str]) -> dict[Any, Any]:
        state: dict[tuple[Any, ...], dict[str, Any]] = {}
        for row in rows:
            key = tuple(normalize(row[name]) for name in self.key)
            if key in state:
                raise AssertionError(f"oracle: key {key} twice in the source snapshot")
            state[key] = {name: row.get(name) for name in columns}
        return state

    def apply(
        self,
        rows: list[dict[str, Any]],
        columns: Sequence[str],
        load_time: dt.datetime,
        run_id: str,
        touched: set[tuple[Any, ...]] | None = None,
    ) -> Counts:
        load_time = utc(load_time)
        for name in columns:
            if name.lower() not in {c.lower() for c in self.columns}:
                self.columns.append(name)
        state = self.keyed(rows, columns)
        counts = Counts()
        current = self.current()
        keys = set(current) | set(state) if touched is None else set(touched)
        for key in sorted(keys, key=repr):
            version = current.get(key)
            values = state.get(key)
            if values is None:
                if version is not None:  # delete of a key with a current row
                    version.valid_to = load_time
                    version.is_current = False
                    version.is_deleted = True
                    counts.deleted += 1
                continue
            new_hash = doc_row_hash(values, columns)
            if version is not None:
                if version.row_hash == new_hash:
                    continue
                version.valid_to = load_time
                version.is_current = False
                counts.updated += 1
            self.versions.append(
                Version(
                    key=key,
                    values=dict(values),
                    row_hash=new_hash,
                    valid_from=load_time,
                    run_id=run_id,
                )
            )
            counts.inserted += 1
        return counts

    def expected_rows(self) -> list[dict[str, Any]]:
        rows = []
        for v in self.versions:
            row = {name: v.values.get(name) for name in self.columns}
            row.update(
                {
                    VALID_FROM: v.valid_from,
                    VALID_TO: v.valid_to,
                    IS_CURRENT: v.is_current,
                    IS_DELETED: v.is_deleted,
                    RUN_ID: v.run_id,
                    ROW_HASH: v.row_hash,
                    LOAD_TYPE_COLUMN: LOAD_TYPE,
                }
            )
            rows.append(row)
        return rows


# ------------------------------------------------------------------------------ checks


def multiset_diff(
    expected: Iterable[dict[str, Any]], actual: Iterable[dict[str, Any]], columns: Sequence[str]
) -> str | None:
    """None when equal as multisets on ``columns``, else a readable diff."""

    def keyed(rows: Iterable[dict[str, Any]]) -> Counter[tuple[Any, ...]]:
        return Counter(tuple(normalize(utc(row.get(c))) for c in columns) for row in rows)

    exp, act = keyed(expected), keyed(actual)
    if exp == act:
        return None
    missing, unexpected = exp - act, act - exp
    return (
        f"rows differ on {list(columns)}: expected {sum(exp.values())}, got {sum(act.values())}; "
        f"missing {sorted(missing.items(), key=repr)[:8]}; "
        f"unexpected {sorted(unexpected.items(), key=repr)[:8]}"
    )


def scd2_violations(rows: list[dict[str, Any]], key: Sequence[str]) -> list[str]:
    """docs/load-types.md "These rules hold after every load", re-stated independently.

    1 at most one current row per key; 2 current <=> valid_to NULL; 3 closed rows have a
    valid_to; 4 versions never overlap and never end before they start; 5 a closed
    version ends exactly when the next starts unless the key was deleted in between;
    6 a deleted version is never current; plus: a closed, not-deleted version is always
    followed by a later version (a change closes and inserts in the same MERGE).
    """

    problems: list[str] = []
    by_key: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for row in rows:
        by_key.setdefault(tuple(normalize(row[name]) for name in key), []).append(canon(row))
    for k, versions in sorted(by_key.items(), key=lambda item: repr(item[0])):
        current = [v for v in versions if v[IS_CURRENT]]
        if len(current) > 1:
            problems.append(f"{k}: {len(current)} current versions")
        for v in versions:
            if v[IS_CURRENT] and v[VALID_TO] is not None:
                problems.append(f"{k}: current version has valid_to {v[VALID_TO]}")
            if not v[IS_CURRENT] and v[VALID_TO] is None:
                problems.append(f"{k}: closed version has NULL valid_to")
            if v[IS_DELETED] and v[IS_CURRENT]:
                problems.append(f"{k}: deleted version is current")
            if v[VALID_FROM] is None:
                problems.append(f"{k}: NULL valid_from")
            elif v[VALID_TO] is not None and v[VALID_TO] < v[VALID_FROM]:
                problems.append(f"{k}: valid_to {v[VALID_TO]} before valid_from {v[VALID_FROM]}")
        ordered = sorted(versions, key=lambda v: (v[VALID_FROM], v[VALID_TO] is None))
        for before, after in zip(ordered, ordered[1:], strict=False):
            if before[VALID_TO] is None:
                problems.append(f"{k}: version from {before[VALID_FROM]} is open but not last")
                continue
            if before[VALID_TO] > after[VALID_FROM]:
                problems.append(
                    f"{k}: versions overlap ({before[VALID_FROM]}..{before[VALID_TO]} and "
                    f"{after[VALID_FROM]}..)"
                )
            elif not before[IS_DELETED] and before[VALID_TO] != after[VALID_FROM]:
                problems.append(f"{k}: gap without a delete before {after[VALID_FROM]}")
        last = ordered[-1]
        if not last[IS_CURRENT] and not last[IS_DELETED]:
            problems.append(f"{k}: last version is closed but not deleted")
    return problems


def frozen_history_problems(
    previous: list[dict[str, Any]],
    rows: list[dict[str, Any]],
    key: Sequence[str],
    load_time: dt.datetime | None,
) -> list[str]:
    """Invariants 7/8: a load only closes current versions and inserts new ones.

    Every earlier row is still there with identical values in every column that existed
    before; a closed row is untouched; a current row is either untouched or closed at
    this load's time; every new row is a current, not-deleted version starting at this
    load's time. (Invariant, not stated in docs beyond "close" and "insert".)
    """

    problems: list[str] = []
    load_time = utc(load_time)

    def ident(row: dict[str, Any]) -> tuple[Any, ...]:
        return (*[normalize(row[name]) for name in key], utc(row[VALID_FROM]))

    new_by_id: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for row in rows:
        new_by_id.setdefault(ident(row), []).append(canon(row))
    seen: set[tuple[Any, ...]] = set()
    for old in map(canon, previous):
        rid = ident(old)
        candidates = new_by_id.get(rid, [])
        if len(candidates) != 1:
            problems.append(f"{rid}: earlier version found {len(candidates)} times after the load")
            continue
        seen.add(rid)
        new = candidates[0]
        frozen = [c for c in old if c not in CLOSING_COLUMNS]
        changed = [c for c in frozen if normalize(old[c]) != normalize(new.get(c))]
        if changed:
            problems.append(
                f"{rid}: history rewritten in {changed}: {[(old[c], new.get(c)) for c in changed]}"
            )
        if not old[IS_CURRENT]:
            moved = [c for c in CLOSING_COLUMNS if normalize(old[c]) != normalize(new[c])]
            if moved:
                problems.append(f"{rid}: closed version changed in {moved}")
        elif not new[IS_CURRENT]:
            if new[VALID_TO] != load_time:
                problems.append(f"{rid}: closed at {new[VALID_TO]}, not at load time {load_time}")
        elif new[IS_DELETED] or new[VALID_TO] is not None:
            problems.append(f"{rid}: current version altered without being closed")
    for rid, candidates in new_by_id.items():
        if rid in seen:
            continue
        for new in candidates:
            if not new[IS_CURRENT] or new[IS_DELETED] or new[VALID_TO] is not None:
                problems.append(f"{rid}: new row is not an open current version: {new}")
            if load_time is not None and new[VALID_FROM] != load_time:
                problems.append(f"{rid}: new row starts at {new[VALID_FROM]} not {load_time}")
    return problems


# ------------------------------------------------------------------------------ harness

#: Session settings for speed only, restored after each test. None of them changes what a
#: load computes:
#: - file-listing parallelism: its default (10000) makes every VACUUM of a tiny table run
#:   several 10000-task jobs (20-40 s per load on a shared 4-CPU host);
#: - one shuffle / snapshot partition and no AQE: fewer tasks for tables of a few rows;
#: - no VACUUM START / VACUUM END commits: two fewer target commits per load (VACUUM still
#:   runs; the history checks treat VACUUM commits as maintenance either way).
SPEED_SETTINGS = {
    "spark.sql.sources.parallelPartitionDiscovery.parallelism": "1",
    "spark.sql.shuffle.partitions": "1",
    "spark.databricks.delta.snapshotPartitions": "1",
    "spark.sql.adaptive.enabled": "false",
    "spark.databricks.delta.vacuum.logging.enabled": "false",
}


class SparkConfMapping(MutableMapping[str, str]):
    """``spark.conf`` as a mapping, so ``monkeypatch.setitem`` restores a setting."""

    def __init__(self, spark: Any) -> None:
        self.spark = spark

    def __getitem__(self, key: str) -> str:
        value = self.spark.conf.get(key, None)
        if value is None:
            raise KeyError(key)
        return str(value)

    def __setitem__(self, key: str, value: str) -> None:
        self.spark.conf.set(key, value)

    def __delitem__(self, key: str) -> None:
        self.spark.conf.unset(key)

    def __iter__(self) -> Iterator[str]:
        return iter(())

    def __len__(self) -> int:
        return 0


def tune_spark(spark: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """Apply SPEED_SETTINGS for one test (monkeypatch restores them)."""

    conf = SparkConfMapping(spark)
    for key, value in SPEED_SETTINGS.items():
        monkeypatch.setitem(conf, key, value)


@dataclass
class Outcome:
    """One load and everything the oracle observed around it."""

    result: Any
    load_time: dt.datetime | None
    pinned: int
    last_loaded: int | None
    previous: list[dict[str, Any]]
    rows: list[dict[str, Any]]
    counts: Counts | None
    problems: list[str] = field(default_factory=list)
    operations: list[str] = field(default_factory=list)


class Scd2Harness:
    """Runs SCD_TYPE_2 loads on a ``World`` and checks each one against the oracle."""

    def __init__(
        self,
        world: World,
        monkeypatch: pytest.MonkeyPatch,
        *,
        key: Sequence[str] = ("id",),
        **feed_specs: Any,
    ) -> None:
        self.world = world
        self.spark = world.spark
        tune_spark(self.spark, monkeypatch)
        self._feeds: dict[tuple[int, int], list[dict[str, Any]]] = {}
        self._schemas: dict[int, Any] = {}
        self._source_id: str | None = None
        self.key = list(key)
        self.feed_specs = dict(feed_specs)
        if "primary_key" not in self.feed_specs and "composite_key" not in self.feed_specs:
            if len(self.key) == 1:
                self.feed_specs["primary_key"] = self.key[0]
            else:
                self.feed_specs["composite_key"] = list(self.key)
        self.model = Scd2Model(self.key)
        self.loads: list[Outcome] = []
        self._cache: tuple[int, list[dict[str, Any]]] | None = None
        self._source_history: list[tuple[int, str]] = []
        self.next_load_time: dt.datetime | None = None
        self._last_load_time: dt.datetime | None = None
        original = incremental_module.load_timestamp

        def spy() -> dt.datetime:
            value = self.next_load_time if self.next_load_time is not None else original()
            self._last_load_time = value
            return value

        monkeypatch.setattr(incremental_module, "load_timestamp", spy)

    # tables -------------------------------------------------------------------
    @property
    def source(self) -> str:
        return self.world.src()

    @property
    def target(self) -> str:
        return self.world.tgt()

    def target_exists(self) -> bool:
        return bool(self.spark.catalog.tableExists(self.target))

    def target_rows(self) -> list[dict[str, Any]]:
        return table_rows(self.spark, self.target) if self.target_exists() else []

    def target_version(self) -> int:
        return latest_version(self.spark, self.target) if self.target_exists() else -1

    def target_history(self) -> list[tuple[int, str]]:
        """(version, operation) of every target commit, oldest first; [] when missing."""

        if not self.target_exists():
            return []
        return sorted(
            (int(row["version"]), str(row["operation"]))
            for row in self.spark.sql(f"DESCRIBE HISTORY {self.target}")
            .select("version", "operation")
            .collect()
        )

    def source_history(self) -> list[tuple[int, str]]:
        return sorted(
            (int(row["version"]), str(row["operation"]))
            for row in self.spark.sql(f"DESCRIBE HISTORY {self.source}")
            .select("version", "operation")
            .collect()
        )

    def _before(self) -> tuple[list[dict[str, Any]], int]:
        """The target's rows and latest version, reusing the last load's read if current."""

        history = self.target_history()
        version = history[-1][0] if history else -1
        if self._cache is not None and self._cache[0] == version:
            return self._cache[1], version
        return self.target_rows(), version

    def current_rows(self) -> list[dict[str, Any]]:
        return [row for row in self.target_rows() if row[IS_CURRENT]]

    def change_feed(self, start: int, end: int) -> list[dict[str, Any]]:
        """The source change feed for versions start..end, read with plain Spark SQL."""

        if (start, end) not in self._feeds:
            self._feeds[(start, end)] = [
                row.asDict(recursive=True)
                for row in self.spark.sql(
                    f"SELECT * FROM table_changes('{self.source}', {start}, {end})"
                ).collect()
            ]
        return self._feeds[(start, end)]

    def source_table_id(self) -> str:
        if self._source_id is None:
            self._source_id = str(self.spark.sql(f"DESCRIBE DETAIL {self.source}").first()["id"])
        return self._source_id

    def last_loaded(self) -> int | None:
        if not self.target_exists():
            return None
        value = table_property(self.spark, self.target, "handuflow.sourceVersion")
        return int(value) if value is not None else None

    # loads ------------------------------------------------------------------
    def run(self, run_id: str | None = None) -> Any:
        """One load, as the dispatcher runs it (no checks)."""

        run_id = run_id or f"run-{len(self.loads) + 1}"
        return self.world.load(LOAD_TYPE, run_id=run_id, **self.feed_specs)

    def load(
        self,
        *,
        run_id: str | None = None,
        expect_mode: str | None = None,
        pinned: int | None = None,
        apply_model: bool = True,
    ) -> Outcome:
        """Run one successful load and verify it completely; return what was observed."""

        run_id = run_id or f"run-{len(self.loads) + 1}"
        previous, previous_target_version = self._before()
        last = self.last_loaded()
        self._source_history = self.source_history()
        pinned = self._source_history[-1][0] if pinned is None else pinned
        self._last_load_time = None
        wall_before = dt.datetime.now(dt.UTC)
        result = self.world.load(LOAD_TYPE, run_id=run_id, **self.feed_specs)
        wall_after = dt.datetime.now(dt.UTC)
        load_time = self._last_load_time
        rows = self.target_rows()
        history = self.target_history()
        latest_target = history[-1][0] if history else -1
        self._cache = (latest_target, rows)
        outcome = Outcome(
            result=result,
            load_time=load_time,
            pinned=pinned,
            last_loaded=last,
            previous=previous,
            rows=rows,
            counts=None,
        )
        outcome.operations = [op for v, op in history if v > previous_target_version]
        problems = outcome.problems

        mode = self._expected_mode(last, pinned)
        if expect_mode is not None and expect_mode != mode:
            problems.append(f"test expected mode {expect_mode} but the oracle says {mode}")
        if not result.success:
            problems.append(f"load not successful: {result}")
        if result.load_mode != mode:
            problems.append(f"load_mode {result.load_mode}, expected {mode}")
        if result.source_version != pinned:
            problems.append(f"source_version {result.source_version}, expected pinned {pinned}")
        if result.target_version != latest_target:
            problems.append(f"target_version {result.target_version}, latest {latest_target}")

        source_rows = snapshot(self.spark, self.source, pinned)
        source_columns = self.columns_at(pinned)
        if mode == "UNCHANGED":
            counts = Counts()
            if outcome.operations:
                problems.append(f"unchanged load wrote target commits {outcome.operations}")
            diff = multiset_diff(previous, rows, list(previous[0]) if previous else [])
            if diff:
                problems.append(f"unchanged load changed the target: {diff}")
        else:
            if apply_model:
                counts = self.model.apply(
                    source_rows,
                    source_columns,
                    load_time,
                    run_id,
                    self.touched_keys(mode, last, pinned),
                )
            else:
                counts = Counts()
            problems.extend(self._history_problems(mode, outcome.operations, counts))
            problems.extend(frozen_history_problems(previous, rows, self.key, load_time))
            if apply_model:
                problems.extend(
                    self._metadata_problems(
                        mode,
                        rows,
                        previous,
                        last,
                        pinned,
                        load_time,
                        wall_before,
                        wall_after,
                    )
                )
        outcome.counts = counts

        actual_counts = (
            result.records_inserted,
            result.records_updated,
            result.records_deleted,
            result.records_written,
        )
        if apply_model and actual_counts != counts.as_tuple():
            problems.append(
                f"LoadResult (inserted, updated, deleted, written) {actual_counts}, "
                f"independent {counts.as_tuple()}"
            )
        expected_read = self._expected_read(mode, last, pinned, len(source_rows))
        if result.records_read != expected_read:
            problems.append(f"records_read {result.records_read}, expected {expected_read}")

        problems.extend(self.state_problems(rows, source_rows, source_columns, pinned))
        if apply_model:
            diff = multiset_diff(
                self.model.expected_rows(),
                rows,
                [*self.model.columns, *SCD_COLUMNS, RUN_ID, ROW_HASH, LOAD_TYPE_COLUMN],
            )
            if diff:
                problems.append(f"target differs from the independent SCD2 model: {diff}")
        self.loads.append(outcome)
        return outcome

    def failed_load(self, *, run_id: str | None = None, pinned: int | None = None) -> Outcome:
        """Run a load that is expected to raise; model a MERGE that committed anyway.

        Returns the outcome with ``result`` set to the exception. If the target received a
        MERGE commit, the model applies the snapshot the attempt pinned at its load time
        (the attempt's MERGE is durable even though progress was not recorded).
        """

        run_id = run_id or f"run-{len(self.loads) + 1}"
        previous, previous_target_version = self._before()
        last = self.last_loaded()
        self._source_history = self.source_history()
        pinned = self._source_history[-1][0] if pinned is None else pinned
        self._last_load_time = None
        error: BaseException | None = None
        try:
            self.world.load(LOAD_TYPE, run_id=run_id, **self.feed_specs)
        except Exception as caught:  # noqa: BLE001 - the injected fault is expected
            error = caught
        load_time = self._last_load_time
        rows = self.target_rows()
        history = self.target_history()
        self._cache = (history[-1][0], rows) if history else None
        outcome = Outcome(
            result=error,
            load_time=load_time,
            pinned=pinned,
            last_loaded=last,
            previous=previous,
            rows=rows,
            counts=None,
            operations=[op for v, op in history if v > previous_target_version],
        )
        if error is None:
            outcome.problems.append("the load was expected to fail but succeeded")
        if "MERGE" in outcome.operations or "CREATE TABLE AS SELECT" in outcome.operations:
            source_rows = snapshot(self.spark, self.source, pinned)
            source_columns = self.columns_at(pinned)
            mode = self._expected_mode(last, pinned)
            outcome.counts = self.model.apply(
                source_rows,
                source_columns,
                load_time,
                run_id,
                self.touched_keys(mode, last, pinned),
            )
            outcome.problems.extend(frozen_history_problems(previous, rows, self.key, load_time))
        else:
            diff = multiset_diff(previous, rows, list(previous[0]) if previous else [])
            if diff:
                outcome.problems.append(f"failed load without a MERGE changed the target: {diff}")
        outcome.problems.extend(scd2_violations(rows, self.key))
        self.loads.append(outcome)
        return outcome

    # oracle pieces ------------------------------------------------------------
    def _expected_mode(self, last: int | None, pinned: int) -> str:
        """docs "The standard load sequence" step 4 and "When the change feed cannot be trusted"."""

        if last is None:
            return "INITIAL"
        if last == pinned:
            return "UNCHANGED"
        if any(op == "RESTORE" for v, op in self._source_history if last < v <= pinned):
            return "SNAPSHOT_COMPARISON"
        return "INCREMENTAL"

    def columns_at(self, version: int) -> list[str]:
        return [f.name for f in self.schema_at(version)]

    def schema_at(self, version: int) -> Any:
        if version not in self._schemas:
            self._schemas[version] = (
                self.spark.read.option("versionAsOf", version).table(self.source).schema
            )
        return self._schemas[version]

    def touched_keys(self, mode: str, last: int | None, pinned: int) -> set[tuple[Any, ...]] | None:
        """The keys of the load's change set, found without handu-flow (see Scd2Model)."""

        if mode == "INITIAL" or last is None:
            return None
        if mode == "SNAPSHOT_COMPARISON":
            # docs/load-types.md "When the change feed cannot be trusted": the snapshot at V
            # is compared with the target's current rows (here: the model's current
            # versions), not with the source at L, which the target no longer matches
            # after an interrupted load (QA defect C24).
            new_columns = self.columns_at(pinned)
            new = self.model.keyed(snapshot(self.spark, self.source, pinned), new_columns)
            current = self.model.current()
            touched = {k for k in current if k not in new}
            for k, values in new.items():
                version = current.get(k)
                if version is None or version.row_hash != doc_row_hash(values, new_columns):
                    touched.add(k)
            return touched
        return {
            tuple(normalize(change[name]) for name in self.key)
            for change in self.change_feed(last + 1, pinned)
        }

    def _expected_read(self, mode: str, last: int | None, pinned: int, at_v: int) -> int:
        if mode == "UNCHANGED":
            return 0
        if mode == "INITIAL" or last is None:
            return at_v
        if mode == "SNAPSHOT_COMPARISON":
            return at_v + len(snapshot(self.spark, self.source, last))
        return len(self.change_feed(last + 1, pinned))

    def _history_problems(self, mode: str, operations: list[str], counts: Counts) -> list[str]:
        """Step 6/7: one data commit (CTAS or one MERGE), then the progress ALTER."""

        data = [op for op in operations if op not in MAINTENANCE_OPERATIONS]
        if mode == "INITIAL":
            expected = [["CREATE TABLE AS SELECT"]]
        elif counts.inserted or counts.updated or counts.deleted:
            expected = [["MERGE", "SET TBLPROPERTIES"]]
        else:  # a MERGE that changes nothing may or may not record a commit
            expected = [["MERGE", "SET TBLPROPERTIES"], ["SET TBLPROPERTIES"]]
        if data not in expected:
            return [f"target commits of this load {operations}, expected one of {expected}"]
        return []

    def _metadata_problems(
        self,
        mode: str,
        rows: list[dict[str, Any]],
        previous: list[dict[str, Any]],
        last: int | None,
        pinned: int,
        load_time: dt.datetime | None,
        wall_before: dt.datetime,
        wall_after: dt.datetime,
    ) -> list[str]:
        """Metadata columns of the versions this load opened (docs "Metadata columns")."""

        problems: list[str] = []
        load_time = utc(load_time)
        opened = [canon(r) for r in rows if r[IS_CURRENT] and utc(r[VALID_FROM]) == load_time]
        latest_change: dict[tuple[Any, ...], int] = {}
        if mode == "INCREMENTAL" and last is not None:
            for change in self.change_feed(last + 1, pinned):
                k = tuple(normalize(change[name]) for name in self.key)
                latest_change[k] = max(latest_change.get(k, -1), int(change["_commit_version"]))
        for row in opened:
            k = tuple(normalize(row[name]) for name in self.key)
            if row[LOAD_TYPE_COLUMN] != LOAD_TYPE:
                problems.append(f"{k}: __x_load_type {row[LOAD_TYPE_COLUMN]}")
            if self.next_load_time is None and not (
                wall_before <= row[INGESTION_DATE] <= wall_after
            ):
                problems.append(f"{k}: __x_ingestion_date {row[INGESTION_DATE]} outside the load")
            if mode == "INCREMENTAL":
                if row[SOURCE_VERSION] != latest_change.get(k):
                    problems.append(
                        f"{k}: __x_source_version {row[SOURCE_VERSION]}, latest change of the "
                        f"key in {last}+1..{pinned} is {latest_change.get(k)}"
                    )
            elif row[SOURCE_VERSION] != pinned:
                problems.append(f"{k}: __x_source_version {row[SOURCE_VERSION]}, expected {pinned}")
        return problems

    def state_problems(
        self,
        rows: list[dict[str, Any]],
        source_rows: list[dict[str, Any]],
        source_columns: Sequence[str],
        pinned: int,
    ) -> list[str]:
        """Invariants 1-6 and 9, the schema, the documented hash and the properties."""

        problems = [f"invariant: {p}" for p in scd2_violations(rows, self.key)]
        harness = check_scd2_invariants(rows, self.key)
        if bool(harness) != bool(problems):
            problems.append(f"harness check_scd2_invariants disagrees: {harness}")
        current = [r for r in rows if r[IS_CURRENT]]
        diff = multiset_diff(source_rows, current, list(source_columns))
        if diff:
            problems.append(f"current rows != source snapshot at V={pinned}: {diff}")
        for row in current:
            # Every business column of the target row: a column added later is NULL in
            # rows loaded before it (left out of the JSON), a removed one is NULL in
            # rows loaded after the removal.
            business = [c for c in row if is_business(c)]
            if row[ROW_HASH] != doc_row_hash(row, business):
                problems.append(f"current row {row} has a row hash that is not the documented one")
        schema = {f.name: f.dataType.simpleString() for f in self.spark.table(self.target).schema}
        for name, kind in EXPECTED_TYPES.items():
            if schema.get(name) != kind:
                problems.append(f"target column {name} is {schema.get(name)}, expected {kind}")
        stray = [c for c in schema if c.startswith("__") and c not in EXPECTED_TYPES]
        if stray:
            problems.append(f"working columns leaked into the target: {stray}")
        source_types = {f.name: f.dataType.simpleString() for f in self.schema_at(pinned)}
        for name, kind in source_types.items():
            if schema.get(name) != kind:
                problems.append(f"business column {name} is {schema.get(name)} in the target")
        expected_props = {
            "handuflow.sourceVersion": str(pinned),
            "handuflow.loadType": LOAD_TYPE,
            "handuflow.sourceTableId": self.source_table_id(),
        }
        actual_props = {
            row["key"]: row["value"]
            for row in self.spark.sql(f"SHOW TBLPROPERTIES {self.target}").collect()
        }
        for name, value in expected_props.items():
            if actual_props.get(name) != value:
                problems.append(f"property {name}={actual_props.get(name)}, expected {value}")
        return problems


def assert_clean(outcome: Outcome, label: str = "") -> None:
    assert not outcome.problems, f"{label}: " + "\n  ".join(outcome.problems)


def versions_of(rows: list[dict[str, Any]], **key: Any) -> list[dict[str, Any]]:
    """The versions of one key, oldest first."""

    selected = [canon(r) for r in rows if all(r[k] == v for k, v in key.items())]
    return sorted(selected, key=lambda r: r[VALID_FROM])


def wrap_once(
    monkeypatch: pytest.MonkeyPatch,
    owner: Any,
    name: str,
    *,
    before: Callable[..., None] | None = None,
    after: Callable[..., None] | None = None,
) -> list[int]:
    """Patch ``owner.name`` so ``before``/``after`` run around the original, once.

    Returns a list whose length is the number of calls seen. ``before`` raising
    simulates a failure before the step; ``after`` raising, a failure after it.
    """

    original = getattr(owner, name)
    calls: list[int] = []

    def wrapper(*args: Any, **kwargs: Any) -> Any:
        calls.append(1)
        first = len(calls) == 1
        if first and before is not None:
            before(*args, **kwargs)
        value = original(*args, **kwargs)
        if first and after is not None:
            after(*args, **kwargs)
        return value

    monkeypatch.setattr(owner, name, wrapper)
    return calls
