"""Independent oracle for INCREMENTAL_CDC loads (QA area ``cdc``).

Everything expected here is computed from the source read with Delta time travel
(``versionAsOf``), the source's change feed read with plain Spark SQL
(``table_changes``), the source's ``DESCRIBE HISTORY``, and plain Python. Nothing calls
handu-flow's change-set reduction, row hash or MERGE code to build an expectation.

The contract checked (docs/load-types.md):

- "After every load, the target's business columns hold exactly the source snapshot
  at V." (INCREMENTAL_CDC)
- Staging holds at most one change per key ("Turning the change feed into one change
  per key"); ``__x_change`` is ``upsert``/``delete`` and is never written to the target.
- Metadata columns: ``__x_run_id``, ``__x_row_hash`` (SHA-256 of the business columns in
  sorted column-name order serialized with ``to_json``), ``__x_load_type``,
  ``__x_ingestion_date`` (one load time per load), ``__x_source_version`` (the source
  commit version the row came from; ``V`` for snapshot rows).
- An upsert with the same hash does nothing, so an unchanged row keeps its metadata.
- Table properties ``handuflow.sourceVersion = V``, ``handuflow.loadType``,
  ``handuflow.sourceTableId``.
- One data commit per load (CREATE TABLE AS SELECT for the initial load, one MERGE
  otherwise), then one ALTER TABLE (SET TBLPROPERTIES) commit, then maintenance.
- LoadResult: rows read / inserted / updated / deleted / written, source_version,
  target_version, load_mode.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from hf_qa_helpers import (
    World,
    business_columns,
    latest_version,
    normalize,
    row_key,
    snapshot,
)
from pyspark.sql import SparkSession

from handuflow.data_flow_manager.dataclass.load_result import LoadResult
from handuflow.platform.exceptions import HanduflowError

LOAD_TYPE = "INCREMENTAL_CDC"
METADATA_TYPES = {
    "__x_run_id": "string",
    "__x_row_hash": "string",
    "__x_load_type": "string",
    "__x_ingestion_date": "timestamp",
    "__x_source_version": "bigint",
}
METADATA = tuple(METADATA_TYPES)
MAINTENANCE_OPERATIONS = ("VACUUM START", "VACUUM END")
PROP_VERSION = "handuflow.sourceVersion"
PROP_LOAD_TYPE = "handuflow.loadType"
PROP_TABLE_ID = "handuflow.sourceTableId"

Key = tuple[Any, ...]


# ------------------------------------------------------------------ independent hash


def _json_value(value: Any) -> Any:
    if isinstance(value, (int, str, bool)) or value is None:
        return value
    raise TypeError(f"the QA hash oracle supports int/str/bool only, got {type(value)!r}")


def expected_row_hash(row: dict[str, Any], columns: Sequence[str]) -> str:
    """SHA-256 of ``to_json(struct(sorted business columns))``, recomputed in Python.

    docs/load-types.md, "Metadata columns": the hash covers the business columns in
    sorted column-name order, serialized with to_json; to_json leaves out null fields
    ("A newly added column that is null does not change existing hashes").
    """

    document = {
        name: _json_value(row[name]) for name in sorted(columns) if row.get(name) is not None
    }
    text = json.dumps(document, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# ------------------------------------------------------------------ plain reads


def table_exists(spark: SparkSession, table: str) -> bool:
    return bool(spark.catalog.tableExists(table))


def location(spark: SparkSession, table: str) -> str:
    return str(spark.sql(f"DESCRIBE DETAIL {table}").first()["location"])


def table_id(spark: SparkSession, table: str) -> str:
    return str(spark.sql(f"DESCRIBE DETAIL {table}").first()["id"])


def properties(spark: SparkSession, table: str) -> dict[str, str]:
    return {row["key"]: row["value"] for row in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}


def read_version(
    spark: SparkSession, table: str, version: int | None = None
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Rows and column types of a Delta table, as of ``version`` (time travel) if given."""

    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    frame = reader.table(table)
    types = {f.name: f.dataType.simpleString() for f in frame.schema.fields}
    return [row.asDict(recursive=True) for row in frame.collect()], types


def schema_types(spark: SparkSession, table: str, version: int | None = None) -> dict[str, str]:
    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    return {f.name: f.dataType.simpleString() for f in reader.table(table).schema.fields}


def history(spark: SparkSession, table: str) -> list[tuple[int, str]]:
    return sorted(
        (int(r["version"]), str(r["operation"]))
        for r in spark.sql(f"DESCRIBE HISTORY {table}").select("version", "operation").collect()
    )


def restore_versions(spark: SparkSession, table: str, start: int, end: int) -> list[int]:
    return [v for v, op in history(spark, table) if start <= v <= end and op == "RESTORE"]


def change_feed(spark: SparkSession, table: str, start: int, end: int) -> list[dict[str, Any]]:
    """The change feed for versions start..end, read with plain Spark SQL."""

    return [
        row.asDict(recursive=True)
        for row in spark.sql(f"SELECT * FROM table_changes('{table}', {start}, {end})").collect()
    ]


def overwrite_source(
    world: World, schema: str, rows: Sequence[tuple[Any, ...]], name: str = "src"
) -> None:
    """INSERT OVERWRITE the source with ``rows`` (one commit; keeps the Delta table id)."""

    view = f"qa_cdc_overwrite_{world.tag}"
    world.spark.createDataFrame(list(rows), schema).createOrReplaceTempView(view)
    columns = ", ".join(f"`{c}`" for c in world.spark.table(world.src(name)).columns)
    world.spark.sql(f"INSERT OVERWRITE TABLE {world.src(name)} SELECT {columns} FROM {view}")
    world.spark.catalog.dropTempView(view)


def staging_table(world: World, target: str = "tgt") -> str:
    """The staging table of ``target``, as the harness's staging layer settings name it."""

    address = world.manifest(LOAD_TYPE, target=target).target_address
    return world.context().staging_layer.get_table_identifier(address.namespace_str, target)


def all_rows(spark: SparkSession, table: str) -> list[dict[str, Any]]:
    return [row.asDict(recursive=True) for row in spark.table(table).collect()]


def multiset_difference(
    expected: Sequence[dict[str, Any]], actual: Sequence[dict[str, Any]], columns: Sequence[str]
) -> str | None:
    """None when the rows are equal as multisets on ``columns``, else a readable diff."""

    want = Counter(row_key(row, columns) for row in expected)
    got = Counter(row_key(row, columns) for row in actual)
    if want == got:
        return None
    missing, unexpected = want - got, got - want
    return (
        f"rows differ on columns {list(columns)}: expected {sum(want.values())} rows, "
        f"got {sum(got.values())}; missing from the target ({sum(missing.values())}): "
        f"{list(missing.items())[:10]}; unexpected in the target "
        f"({sum(unexpected.values())}): {list(unexpected.items())[:10]}"
    )


def plain(rows: Sequence[dict[str, Any]], columns: Sequence[str]) -> list[tuple[Any, ...]]:
    """Rows as sorted tuples on ``columns`` (for readable assertions)."""

    return sorted((tuple(normalize(r.get(c)) for c in columns) for r in rows), key=repr)


# ------------------------------------------------------------------ table states


@dataclass
class TableSnapshot:
    """Everything about a table that a failed load must leave untouched."""

    exists: bool
    rows: list[tuple[Any, ...]] = field(default_factory=list)
    columns: list[str] = field(default_factory=list)
    history: list[tuple[int, str]] = field(default_factory=list)
    properties: dict[str, str] = field(default_factory=dict)
    table_id: str | None = None

    @classmethod
    def read(cls, spark: SparkSession, table: str) -> TableSnapshot:
        if not table_exists(spark, table):
            return cls(exists=False)
        frame = spark.table(table)
        columns = list(frame.columns)
        rows = sorted(
            (tuple(normalize(v) for v in row) for row in frame.collect()),
            key=repr,
        )
        return cls(
            exists=True,
            rows=rows,
            columns=columns,
            history=history(spark, table),
            properties=properties(spark, table),
            table_id=table_id(spark, table),
        )


@dataclass
class TargetState:
    """The target before a load: rows keyed by business key, columns, version, properties."""

    rows: dict[Key, dict[str, Any]]
    duplicates: list[Key]
    columns: list[str]
    types: dict[str, str]
    version: int
    properties: dict[str, str]
    history: list[tuple[int, str]]
    raw: list[dict[str, Any]] = field(default_factory=list)

    @property
    def last_loaded(self) -> int | None:
        value = self.properties.get(PROP_VERSION)
        return int(value) if value is not None else None

    @classmethod
    def read(cls, spark: SparkSession, table: str, key: Sequence[str]) -> TargetState | None:
        if not table_exists(spark, table):
            return None
        frame = spark.table(table)
        rows: dict[Key, dict[str, Any]] = {}
        duplicates: list[Key] = []
        raw = [row.asDict(recursive=True) for row in frame.collect()]
        for row in raw:
            k = row_key(row, key)
            if k in rows:
                duplicates.append(k)
            rows[k] = row
        commits = history(spark, table)
        return cls(
            rows=rows,
            duplicates=duplicates,
            columns=list(frame.columns),
            types={f.name: f.dataType.simpleString() for f in frame.schema.fields},
            version=max(v for v, _ in commits),
            properties=properties(spark, table),
            history=commits,
            raw=raw,
        )


# ------------------------------------------------------------------ checker


@dataclass
class Outcome:
    """A load attempt: the LoadResult, or the HanduflowError it raised."""

    result: LoadResult | None
    error: HanduflowError | None


@dataclass
class CdcChecker:
    """Runs INCREMENTAL_CDC loads through the harness and checks the contract after each."""

    world: World
    key: Sequence[str] = ("id",)
    source: str = "src"
    target: str = "tgt"
    manifest: dict[str, Any] = field(default_factory=dict)
    maintenance: Sequence[str] = MAINTENANCE_OPERATIONS
    runs: int = 0
    log: list[str] = field(default_factory=list)
    #: Lines added to every failure message (for example the trace of a random test).
    notes: list[str] = field(default_factory=list)

    # tables ----------------------------------------------------------------
    @property
    def spark(self) -> SparkSession:
        return self.world.spark

    @property
    def src(self) -> str:
        return self.world.src(self.source)

    @property
    def tgt(self) -> str:
        return self.world.tgt(self.target)

    @property
    def stg(self) -> str:
        return staging_table(self.world, self.target)

    def source_version(self) -> int:
        return latest_version(self.spark, self.src)

    def source_table_id(self) -> str:
        return table_id(self.spark, self.src)

    def target_rows(self, columns: Sequence[str] | None = None) -> list[tuple[Any, ...]]:
        rows = all_rows(self.spark, self.tgt)
        return plain(rows, columns or business_columns(self.spark.table(self.tgt).columns))

    def source_rows(
        self, version: int | None = None, columns: Sequence[str] | None = None
    ) -> list[tuple[Any, ...]]:
        rows = snapshot(self.spark, self.src, version)
        return plain(rows, columns or list(self.spark.table(self.src).columns))

    def freeze(self) -> tuple[TableSnapshot, TableSnapshot]:
        """Target and staging as they are now (to show a failed load wrote nothing)."""

        return TableSnapshot.read(self.spark, self.tgt), TableSnapshot.read(self.spark, self.stg)

    # loads -----------------------------------------------------------------
    def _kwargs(self, overrides: dict[str, Any]) -> dict[str, Any]:
        kwargs: dict[str, Any] = {"source": self.source, "target": self.target}
        if len(self.key) == 1 and "composite_key" not in self.manifest:
            kwargs["primary_key"] = self.key[0]
        kwargs.update(self.manifest)
        kwargs.update(overrides)
        return kwargs

    def next_run_id(self) -> str:
        self.runs += 1
        return f"qa-cdc-run-{self.runs}"

    def raw_load(self, run_id: str | None = None, **overrides: Any) -> LoadResult:
        """One INCREMENTAL_CDC load, without checks."""

        return self.world.load(
            LOAD_TYPE, run_id=run_id or self.next_run_id(), **self._kwargs(overrides)
        )

    def attempt(self, run_id: str | None = None, **overrides: Any) -> Outcome:
        """One load; a HanduflowError is returned instead of raised."""

        try:
            return Outcome(self.raw_load(run_id, **overrides), None)
        except HanduflowError as error:
            return Outcome(None, error)

    def load(
        self,
        *,
        expect_mode: str | None = None,
        run_id: str | None = None,
        check_staging: bool = True,
        **overrides: Any,
    ) -> LoadResult:
        """One load, then every contract check against the independent oracle."""

        result = self.load_or_refuse(
            (), expect_mode=expect_mode, run_id=run_id, check_staging=check_staging, **overrides
        )
        assert result is not None
        return result

    def load_or_refuse(
        self,
        allowed_errors: Sequence[Any],
        *,
        expect_mode: str | None = None,
        run_id: str | None = None,
        check_staging: bool = True,
        **overrides: Any,
    ) -> LoadResult | None:
        """One load that must either succeed and pass every contract check, or fail with
        one of ``allowed_errors`` and write nothing to the target (then None is returned).
        """

        run_id = run_id or self.next_run_id()
        frozen = self.freeze() if allowed_errors else None
        before = TargetState.read(self.spark, self.tgt, self.key)
        pinned = self.source_version()
        mode = self.expected_mode(before, pinned)
        staging_before = (
            TableSnapshot.read(self.spark, self.stg)
            if mode == "UNCHANGED"
            else TableSnapshot(False)
        )
        # PySpark returns timestamps as naive datetimes in the Python process's local time.
        started = dt.datetime.now()
        refused: HanduflowError | None = None
        try:
            result = self.raw_load(run_id, **overrides)
        except HanduflowError as error:
            if error.error not in allowed_errors:
                raise
            refused = error
        finished = dt.datetime.now()
        if refused is not None:
            assert frozen is not None
            assert_unchanged(frozen, self.freeze(), staging=False)
            self.log.append(f"refused with {refused.code}")
            return None
        window = (started - dt.timedelta(seconds=2), finished + dt.timedelta(seconds=2))
        self.verify(
            result,
            before=before,
            staging_before=staging_before,
            pinned=pinned,
            mode=mode,
            run_id=run_id,
            window=window,
            expect_mode=expect_mode,
            check_staging=check_staging,
        )
        return result

    def expected_mode(self, before: TargetState | None, pinned: int) -> str:
        """docs/load-types.md, "Decide what to do" and "When the change feed cannot be trusted"."""

        last = before.last_loaded if before is not None else None
        if before is None:
            return "INITIAL"
        if last == pinned:
            return "UNCHANGED"
        if last is not None and restore_versions(self.spark, self.src, last + 1, pinned):
            return "SNAPSHOT_COMPARISON"
        return "INCREMENTAL"

    # verification -----------------------------------------------------------
    def verify(
        self,
        result: LoadResult,
        *,
        before: TargetState | None,
        staging_before: TableSnapshot,
        pinned: int,
        mode: str,
        run_id: str,
        window: tuple[dt.datetime, dt.datetime],
        expect_mode: str | None,
        check_staging: bool,
    ) -> None:
        spark = self.spark
        problems: list[str] = []
        version = pinned
        last = before.last_loaded if before is not None else None

        if expect_mode is not None and expect_mode != mode:
            problems.append(f"oracle mode {mode} but the test expects {expect_mode}")

        if not result.success:
            problems.append(f"result.success is {result.success}")
        if result.load_type != LOAD_TYPE:
            problems.append(f"result.load_type {result.load_type}")
        if result.load_mode != mode:
            problems.append(f"load_mode {result.load_mode}, expected {mode}")
        if result.source_version != version:
            problems.append(f"source_version {result.source_version}, expected V={version}")

        snap, source_types = read_version(spark, self.src, version)
        current = list(source_types)  # business columns at V (source columns at V)
        expected = {row_key(r, self.key): r for r in snap}
        if len(expected) != len(snap):
            problems.append("oracle: the source snapshot at V has duplicate keys")

        after = TargetState.read(spark, self.tgt, self.key)
        if after is None:
            raise AssertionError(f"target {self.tgt} does not exist after a successful load")

        # ---- business columns == snapshot at V (row multisets), key uniqueness
        actual_rows = after.raw
        difference = multiset_difference(snap, actual_rows, current)
        if difference is not None:
            problems.append(f"target vs source@V {difference}")
        if after.duplicates:
            problems.append(f"duplicate keys in the target: {after.duplicates[:10]}")

        # ---- schema and types
        lowered_current = {c.lower() for c in current}
        previous_business = business_columns(before.columns) if before is not None else []
        removed = [c for c in previous_business if c.lower() not in lowered_current]
        expected_columns = {c.lower() for c in current} | {c.lower() for c in removed}
        expected_columns |= set(METADATA)
        actual_columns = {c.lower() for c in after.columns}
        if actual_columns != expected_columns:
            problems.append(
                f"target columns {sorted(actual_columns)}, expected {sorted(expected_columns)}"
            )
        if "__x_change" in actual_columns:
            problems.append("__x_change was written to the target")
        target_types = {name.lower(): t for name, t in after.types.items()}
        for name, kind in source_types.items():
            if target_types.get(name.lower()) not in (None, kind):
                problems.append(f"column {name}: target type {target_types[name.lower()]}, {kind}")
        for name, kind in METADATA_TYPES.items():
            if target_types.get(name) != kind:
                problems.append(f"metadata column {name}: type {target_types.get(name)}")

        # ---- properties, version, history
        props = after.properties
        if props.get(PROP_VERSION) != str(version):
            problems.append(f"{PROP_VERSION}={props.get(PROP_VERSION)}, expected {version}")
        if props.get(PROP_LOAD_TYPE) != LOAD_TYPE:
            problems.append(f"{PROP_LOAD_TYPE}={props.get(PROP_LOAD_TYPE)}")
        if props.get(PROP_TABLE_ID) != self.source_table_id():
            problems.append(f"{PROP_TABLE_ID}={props.get(PROP_TABLE_ID)} is not the source id")
        if result.target_version != after.version:
            problems.append(f"target_version {result.target_version}, table at {after.version}")

        previous_versions = {v for v, _ in before.history} if before is not None else set()
        new_ops = [op for v, op in after.history if v not in previous_versions]

        if mode == "UNCHANGED":
            assert before is not None
            if new_ops:
                problems.append(f"an unchanged source still wrote target commits {new_ops}")
            if plain(actual_rows, after.columns) != plain(
                list(before.rows.values()), before.columns
            ):
                problems.append("an unchanged source changed the target rows")
            staging_after = TableSnapshot.read(spark, self.stg)
            if staging_after != staging_before:
                problems.append("an unchanged source rewrote the staging table")
            counts = (
                result.records_read,
                result.records_inserted,
                result.records_updated,
                result.records_deleted,
                result.records_written,
            )
            if counts != (0, 0, 0, 0, 0):
                problems.append(f"UNCHANGED counts {counts}, expected all 0")
            self._finish(problems, result)
            return

        staged = all_rows(spark, self.stg)
        data_op = "CREATE TABLE AS SELECT" if mode == "INITIAL" else "MERGE"
        expected_ops = [data_op] + ([] if mode == "INITIAL" else ["SET TBLPROPERTIES"])
        expected_ops += list(self.maintenance)
        # Delta does not commit a MERGE whose source (the staging table) is empty.
        allowed = [expected_ops] + ([expected_ops[1:]] if not staged and mode != "INITIAL" else [])
        if new_ops not in allowed:
            problems.append(f"target commits of this load {new_ops}, expected {expected_ops}")

        # ---- which keys this load had to change, and from which commit
        touched: dict[Key, int] = {}
        records_read: int
        if mode == "INITIAL":
            touched = dict.fromkeys(expected, version)
            records_read = len(snap)
        elif mode == "INCREMENTAL":
            assert last is not None
            feed = change_feed(spark, self.src, last + 1, version)
            records_read = len(feed)
            for row in feed:
                k = row_key(row, self.key)
                touched[k] = max(touched.get(k, -1), int(row["_commit_version"]))
        else:  # SNAPSHOT_COMPARISON
            # docs/load-types.md "When the change feed cannot be trusted": the snapshot at V
            # is compared with what the target holds (not with the source at L, which the
            # target no longer matches after an interrupted run: QA defect C24). Both
            # snapshots are read and counted.
            assert last is not None and before is not None
            old, _ = read_version(spark, self.src, last)
            records_read = len(old) + len(snap)
            target_hashes = {k: r["__x_row_hash"] for k, r in before.rows.items()}
            for k, row in expected.items():
                if target_hashes.get(k) != expected_row_hash(row, current):
                    touched[k] = version
            for k in target_hashes:
                if k not in expected:
                    touched[k] = version

        # ---- per-row metadata
        prev_rows = before.rows if before is not None else {}
        inserted = updated = 0
        written_times: set[Any] = set()
        for k, source_row in expected.items():
            row = after.rows.get(k)
            if row is None:
                continue  # already reported by the multiset comparison
            new_hash = expected_row_hash(source_row, current)
            prev = prev_rows.get(k)
            if prev is None or (k in touched and prev["__x_row_hash"] != new_hash):
                if prev is None:
                    inserted += 1
                else:
                    updated += 1
                exp_version = touched.get(k)
                checks = {
                    "__x_run_id": run_id,
                    "__x_row_hash": new_hash,
                    "__x_load_type": LOAD_TYPE,
                    "__x_source_version": exp_version,
                }
                for name, value in checks.items():
                    if value is not None and row[name] != value:
                        problems.append(f"key {k}: {name}={row[name]!r}, expected {value!r}")
                for name in removed:
                    if row.get(name) is not None:
                        problems.append(f"key {k}: removed column {name} is {row[name]!r}")
                stamp = row["__x_ingestion_date"]
                written_times.add(stamp)
                if stamp is None or not window[0] <= stamp <= window[1]:
                    problems.append(f"key {k}: __x_ingestion_date {stamp} outside {window}")
            else:
                for name in (*METADATA, *removed):
                    if normalize(row.get(name)) != normalize(prev.get(name)):
                        problems.append(
                            f"key {k} is unchanged but {name} changed: "
                            f"{prev.get(name)!r} -> {row.get(name)!r}"
                        )
        if len(written_times) > 1:
            problems.append(f"rows of one load have {len(written_times)} different load times")
        deleted = sum(1 for k in prev_rows if k not in expected)

        counts = {
            "records_read": (result.records_read, records_read),
            "records_inserted": (result.records_inserted, inserted),
            "records_updated": (result.records_updated, updated),
            "records_deleted": (result.records_deleted, deleted),
            "records_written": (result.records_written, inserted + updated),
        }
        for name, (got, want) in counts.items():
            if got != want:
                problems.append(f"{name}={got}, expected {want}")

        # ---- staging: at most one change per key, upsert iff the key is at V
        if check_staging:
            problems += self._check_staging(staged, expected, touched, current, mode)

        self._finish(problems, result)

    def _check_staging(
        self,
        staged: list[dict[str, Any]],
        expected: dict[Key, dict[str, Any]],
        touched: dict[Key, int],
        current: list[str],
        mode: str,
    ) -> list[str]:
        problems: list[str] = []
        keys = Counter(row_key(r, self.key) for r in staged)
        twice = [k for k, n in keys.items() if n > 1]
        if twice:
            problems.append(f"staging has more than one change for keys {twice[:10]}")
        if set(keys) != set(touched):
            problems.append(
                f"staged keys differ from the changed keys: missing "
                f"{sorted(set(touched) - set(keys), key=repr)[:10]}, extra "
                f"{sorted(set(keys) - set(touched), key=repr)[:10]}"
            )
        for row in staged:
            k = row_key(row, self.key)
            change = row.get("__x_change")
            want = "upsert" if k in expected else "delete"
            if mode == "INITIAL" and change is None:
                continue
            if change != want:
                problems.append(f"staging key {k}: __x_change={change!r}, expected {want}")
            if k in touched and row.get("__x_source_version") != touched[k]:
                problems.append(
                    f"staging key {k}: __x_source_version={row.get('__x_source_version')}, "
                    f"expected {touched[k]}"
                )
            if want == "upsert":
                source_row = expected[k]
                values = {c: normalize(row.get(c)) for c in current}
                if values != {c: normalize(source_row.get(c)) for c in current}:
                    problems.append(f"staging upsert {k} is not the source row at V: {values}")
                if row.get("__x_row_hash") != expected_row_hash(source_row, current):
                    problems.append(f"staging key {k}: wrong __x_row_hash")
        return problems

    def _finish(self, problems: list[str], result: LoadResult) -> None:
        self.log.append(f"{result.load_mode} V={result.source_version}: {len(problems)} problems")
        if problems:
            raise AssertionError(
                "INCREMENTAL_CDC contract violated:\n  - "
                + "\n  - ".join(problems)
                + f"\n  result: {result}"
                + (f"\n  notes: {self.notes}" if self.notes else "")
            )


def assert_unchanged(
    before: tuple[TableSnapshot, TableSnapshot],
    after: tuple[TableSnapshot, TableSnapshot],
    *,
    staging: bool = True,
) -> None:
    """A failed load wrote nothing: the target (and staging) are exactly as before."""

    assert after[0] == before[0], f"the failed load changed the target:\n{before[0]}\n{after[0]}"
    if staging:
        assert after[1] == before[1], "the failed load changed the staging table"


def expect_error(
    checker: CdcChecker,
    error: Any,
    *,
    staging: bool = True,
    **overrides: Any,
) -> HanduflowError:
    """The load fails with ``error`` and leaves the target (and staging) untouched.

    docs/load-types.md, "The standard load sequence" 3: "Any failure stops the load
    before anything is written."
    """

    before = checker.freeze()
    outcome = checker.attempt(**overrides)
    after = checker.freeze()
    assert outcome.error is not None, f"the load succeeded, expected {error.code}: {outcome}"
    assert outcome.error.error is error, f"got {outcome.error.code}, expected {error.code}"
    assert_unchanged(before, after, staging=staging)
    return outcome.error
