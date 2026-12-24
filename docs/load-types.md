# Load types

Every feed names one load type in `load_details.type`. handu-flow has four:

| Load type | What the target holds | How changes are found |
|---|---|---|
| `FULL_LOAD` | An exact copy of the source | The whole source, whenever its version changed |
| `APPEND_LOAD` | Every row ever added to the source | Delta Change Data Feed: inserted rows only |
| `INCREMENTAL_CDC` | The current state of the source | Delta Change Data Feed: inserts, updates and deletes |
| `SCD_TYPE_2` | The current state plus the full history of every key | Delta Change Data Feed: inserts, updates and deletes |

This page is the contract for all four. The tests under
`tests/integration/data_flow_manager/` check it.

## The standard load sequence

Every load type, every run, follows the same steps in this order:

1. **Pin the source version.** Read the source's latest Delta version `V` once. Every
   read of the source in this load uses `V` (`versionAsOf V`, or a change feed read
   ending at `V`). Changes committed while the load runs are picked up by the next run.
2. **Find the last loaded version.** `L` is the target's `handuflow.sourceVersion`
   table property. It is unset when the target does not exist yet.
3. **Check preconditions** (below). Any failure stops the load before anything is written.
4. **Decide what to do.**
   - `L` unset: an **initial load**, from the source snapshot at `V`.
   - `L == V`: the source is unchanged. Nothing is written to staging or target. The
     result is a successful `LoadResult` with 0 rows.
   - `L < V`: an **incremental load**, from the change feed for versions `L+1 … V`.
     `FULL_LOAD` reloads the snapshot at `V`.
   - `L > V`: the source went back in time (it was recreated or restored). The load
     fails with `SOURCE_VERSION_REGRESSED`. To recover, drop the target and run again
     (initial load).
5. **Write the staging table.** The staging table (one per target, named by the staging
   layer settings) is dropped and rewritten with this load's change set plus the
   metadata columns. Staging is always complete before the target is touched.
6. **Load the target from staging, and only from staging**, in a single Delta commit:
   an overwrite, append or one `MERGE`, depending on the load type (below).
7. **Record progress.** Set the target properties `handuflow.sourceVersion = V` and
   `handuflow.loadType`.
8. **Maintain.** Apply `partition_columns`, run `optimize_command` when enabled, and run
   vacuum with `feed_meta.vacuum_hours`. The load records `vacuum_hours` as the target's
   `delta.deletedFileRetentionDuration` together with its progress (Delta 4.5 ignores
   `VACUUM ... RETAIN n HOURS` and uses that property), so VACUUM keeps exactly
   `vacuum_hours` of history. Delta requires `delta.logRetentionDuration` to be at least
   as long, so a `vacuum_hours` above the target's log retention (30 days by default)
   raises `delta.logRetentionDuration` to `vacuum_hours` in the same commit; a longer log
   retention is kept. A failure of this step is raised as `PARTITIONING_FAILED`,
   `OPTIMIZE_FAILED` or `VACUUM_FAILED`; the data and progress are already committed.
   Two limits of partitioning (Delta's, not handu-flow's) apply:
   - A `STRING` partition value `''` is stored by Delta as the null partition, so it
     reads back as `NULL`, and the stored `__x_row_hash` (computed on `''`) no longer
     matches the row. Do not partition on a column that can hold `''`, or map `''` to
     another value in the source first.
   - Changing `partition_columns` of an existing target rewrites the whole table. A
     consumer that reads the target's change feed (an `APPEND_LOAD`, `INCREMENTAL_CDC`
     or `SCD_TYPE_2` feed whose source is this target) cannot read across that rewrite
     and fails with `CHANGE_FEED_UNAVAILABLE`; see "Recovering from
     CHANGE_FEED_UNAVAILABLE". Choose the partition columns of a chained target when it
     is created.
9. **Report.** Return a `LoadResult` with the rows read, inserted, updated, deleted and
   written.

If a run stops between steps 6 and 7, the next run reads the same change range again.
Every load type is safe to re-run in that case: see "Re-runs" below.

Right before step 6, an incremental load reads the target's `handuflow.sourceVersion`
again. If another run of the same feed recorded progress in the meantime, this run
writes nothing and starts again from step 1 (see "Overlapping runs" below).

A load also returns the target's Delta version after its commit (and after any
optimize). The system restore point records it (see `restore.md`).

## Keys

The business key is `feed_specs.composite_key` when that list is given, otherwise
`[feed_specs.primary_key]`.

`INCREMENTAL_CDC` and `SCD_TYPE_2` match on the key and refuse bad keys:

- A key column missing from the source: `KEY_COLUMN_MISSING`.
- A null in any key column of the change set: `NULL_KEY`.
- The same key twice in an initial-load snapshot, twice in one source commit, or twice
  in the source snapshot at `V` for a key whose changes in `L+1 … V` show it was held
  twice (see "Turning the change feed into one change per key"): `DUPLICATE_KEY`.

`APPEND_LOAD` does not match on keys.

## Preconditions

| Check | Applies to | When | Error |
|---|---|---|---|
| Source and target `format` are `delta` | `APPEND_LOAD`, `INCREMENTAL_CDC`, `SCD_TYPE_2` | validation | validation error |
| `custom_selection.enabled` is not `true` | `APPEND_LOAD`, `INCREMENTAL_CDC`, `SCD_TYPE_2` | validation | validation error |
| Each target table is written by only one feed | all | validation | validation error |
| Source has `delta.enableChangeDataFeed = true` | `APPEND_LOAD`, `INCREMENTAL_CDC`, `SCD_TYPE_2` | load | `CHANGE_FEED_NOT_ENABLED` |
| Change data exists for every version `L+1 … V` (not vacuumed, enabled in time) | incremental loads | load | `CHANGE_FEED_UNAVAILABLE` |
| Change data (or the older snapshot of a snapshot comparison) can be read | incremental loads | load | `CHANGE_FEED_READ_FAILED` |
| An existing target was loaded by the same load type (`handuflow.loadType`) | all | load | `LOAD_TYPE_MISMATCH` |
| An existing target without `handuflow.loadType` is not reused | `APPEND_LOAD`, `INCREMENTAL_CDC`, `SCD_TYPE_2` | load | `TARGET_NOT_MANAGED` |
| No source column starts with `__x_` or is named `_change_type`, `_commit_version` or `_commit_timestamp` | all | load | `RESERVED_COLUMN` |

`FULL_LOAD` still replaces an existing target that has no `handuflow.loadType`, as it
always has. It refuses a target that another load type manages. This stops, for example,
a `FULL_LOAD` feed from overwriting `SCD_TYPE_2` history.

`CHANGE_FEED_UNAVAILABLE` is only raised when the change data (or a snapshot) really
does not exist: Delta reports it missing, a change data or data file was vacuumed, the
history no longer holds the versions, or the change feed cannot be read across a schema
change. Any other failure while reading it (a network or storage error, a lost executor)
is `CHANGE_FEED_READ_FAILED`. Nothing has been written then and the change data may
still exist: run the load again, and do not drop the target.

### Recovering from CHANGE_FEED_UNAVAILABLE

Set this property on the target:

```sql
ALTER TABLE <target> SET TBLPROPERTIES ('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON')
```

The next run then works out the changes of `L+1 … V` by a snapshot comparison (as in
"When the change feed cannot be trusted" below) instead of reading the change feed, and
removes the property once it has recorded its progress. Nothing already in the target is
lost. Changes that cancel out inside the range are not seen: an `APPEND_LOAD` does not
append a row that was inserted and deleted again within `L+1 … V`, and an `SCD_TYPE_2`
target gets one new version per key for the whole range.

This needs the source snapshot at `L` (for `APPEND_LOAD`: at the highest
`__x_source_version` already appended). If that snapshot is no longer readable either,
the load fails with `CHANGE_FEED_UNAVAILABLE` again. The only remaining recovery is to
drop the target, so the next run does an initial load from the source snapshot at `V`:

- `INCREMENTAL_CDC` loses nothing (the target only holds the current state).
- `APPEND_LOAD` **loses every appended row that the source no longer holds** at `V`
  (rows deleted or updated at the source since they were appended).
- `SCD_TYPE_2` **loses all history**: only the current state at `V` is loaded.

Keep a copy of an `APPEND_LOAD` or `SCD_TYPE_2` target before dropping it.
`SOURCE_VERSION_REGRESSED` (the source was recreated or went back in time) has the same
recovery and the same losses.

## Metadata columns

Staging rows carry these columns, and the target keeps them:

| Column | Meaning |
|---|---|
| `__x_run_id` | Run that loaded the row |
| `__x_row_hash` | SHA-256 of the row's business columns (below) |
| `__x_load_type` | Load type that loaded the row |
| `__x_ingestion_date` | Time the row was staged |
| `__x_source_version` | Source commit version the row came from (`V` for snapshot rows) |

Business columns are all source columns except the reserved ones. The row hash covers
the business columns in **sorted column-name order**, serialized with `to_json`. So:

- Reordering source columns never looks like a change.
- A newly added column that is null does not change existing hashes.
- The hash does not depend on session settings: `to_json` runs with the time zone UTC,
  microsecond timestamps and `ignoreNullFields = true` passed explicitly, and `DATE` and
  `TIMESTAMP` values are written as the default formatter writes them
  (`yyyy-MM-dd`, `yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'` in UTC), from the proleptic Gregorian
  calendar, whatever `spark.sql.legacy.timeParserPolicy` says.
- Values whose `to_json` text would not identify them are written so that it does,
  without changing the text, and so the hash, of any other value: a `STRING` that is not
  valid UTF-8 is written as its repaired text followed by U+FFFD and the hex of its
  bytes (to_json alone writes every invalid byte as U+FFFD, so different values
  collided), and a `MAP` whose keys are `BINARY`, `ARRAY` or `STRUCT` is written as the
  array of its entries sorted by key (to_json alone wrote such a key as a JVM object
  identity, different on every read).
- A `MAP` with other keys is written in the order Spark stores its entries, so the same
  entries stored in another order give another hash.

Delta's change feed itself returns some values differently from the table: in Delta
4.5 a `STRING` that is not valid UTF-8 comes back with U+FFFD, and a `DATE` from
1582-10-05 to 1582-10-14 comes back as 1582-10-15. The incremental load types read
changes from the change feed, so the target stores those values as the change feed
returns them.

Staging rows for `INCREMENTAL_CDC` and `SCD_TYPE_2` also carry `__x_change`
(`upsert` or `delete`). It is never written to the target.

`SCD_TYPE_2` targets also have:

| Column | Meaning |
|---|---|
| `__x_valid_from` | When this version became current (load time) |
| `__x_valid_to` | When it stopped being current; `NULL` while current |
| `__x_is_current` | `true` for the current version of a key |
| `__x_is_deleted` | `true` on the version that was closed because the key was deleted |

The load time is captured once per load, so every row a load writes has the same
timestamp. An `SCD_TYPE_2` load whose load time (the driver's clock) is not later than
every `__x_valid_from` and `__x_valid_to` already in the target fails with
`LOAD_TIME_NOT_AFTER_TARGET` before the target is written, so a driver clock that is
behind never closes a version before it started.

## When the change feed cannot be trusted

A source's history can contain a `RESTORE` commit in the range `L+1 … V`. This happens
when the source is another feed's target and a system restore rolled it back (see
`restore.md`). It is not certain that the change feed represents a `RESTORE` correctly.

In that case (and when the target property `handuflow.nextLoadMode` asks for it, see
"Recovering from CHANGE_FEED_UNAVAILABLE"), `APPEND_LOAD`, `INCREMENTAL_CDC` and
`SCD_TYPE_2` work out the changes by a snapshot comparison (time travel) instead of
reading the change feed:

- **`INCREMENTAL_CDC` and `SCD_TYPE_2`:** compare the source snapshot at `V` with what
  the target holds now (for `SCD_TYPE_2`, its current rows), on the key and the row
  hash. A key that is new or whose hash differs becomes an upsert; a key the target has
  but the snapshot at `V` does not becomes a delete. Comparing with the target, not
  with the source snapshot at `L`, keeps the result right after a run that stopped
  between steps 6 and 7: such a target already holds changes after `L`.
- **`APPEND_LOAD`:** rows present at `V` and not at `L` (`EXCEPT ALL` on the business
  columns) are appended.

The load logs at WARNING that it used a snapshot comparison, and why. The source snapshot
at `L` must be readable for every load type; if either snapshot does not exist any more,
the load fails with `CHANGE_FEED_UNAVAILABLE` (a read that fails for another reason is
`CHANGE_FEED_READ_FAILED`).

## Turning the change feed into one change per key

`INCREMENTAL_CDC` and `SCD_TYPE_2` reduce the change feed for versions `L+1 … V` to at
most one change per key:

1. **Within one source commit, per key:**
   - an `insert` or `update_postimage` row makes the change an **upsert** with that row's
     values. Two such rows for one key in one commit is a `DUPLICATE_KEY` error;
   - otherwise, a `delete` or `update_preimage` row makes it a **delete**.

   This covers ordinary updates (pre- and postimage share the key, so the result is an
   upsert), key changes (the old key gets a delete, the new key an upsert) and overwrites
   (delete plus insert of the same key, so the result is an upsert).
2. **Across commits:** the change from the highest commit version wins.

   This is only right while the key is unique in the source at every commit. So, per
   key, the load counts each `insert` and `update_postimage` row as +1 and each
   `delete` and `update_preimage` row as -1, commit by commit, starting from the
   key's rows at `L`: one if the target holds the key, none if it does not. While the
   key is unique, the running total stays at 0 or 1. A key whose total leaves that
   range (it was inserted while it already existed, another row was moved onto it, or
   two rows with it were inserted together) is resolved from the source snapshot at
   `V` instead: held once at `V`, it is an upsert of that row; not held, a delete;
   held more than once, `DUPLICATE_KEY`. Such a key keeps the commit version of its
   last change as `__x_source_version`. Ordinary inserts, updates and deletes never
   need the snapshot.

## Loading the target from staging

### FULL_LOAD

The target is overwritten with the staging rows in one commit, schema included. Added
source columns appear, dropped ones disappear and type changes apply.

With `custom_selection`, the SQL file's query replaces the source read. Spark resolves
each table the query names when the query runs, so the query reads the latest snapshot
of each of them, not the source at `V`: a source commit that lands while the load runs
can be loaded under the version `V`. Change detection only follows the declared source:
when only another table the query reads changes, the next run is `UNCHANGED` and the
target follows that change at the next commit of the source. Point `source` at the
table that changes, or make sure the source gets a commit when the other tables change.

### APPEND_LOAD

- **Initial load:** all rows of the snapshot at `V`.
- **Incremental load:** the change feed rows with `_change_type = insert` for versions
  `L+1 … V`. Updates and deletes in the source are ignored by design.

  If the range holds update or delete changes, the load logs a WARNING listing those
  commit versions. That means the source is not append-only. An overwrite of the source
  shows up as a delete of every old row and an insert of every new row, so its rows are
  appended again.
- **Writing the target:** staging rows are appended in one commit. Before appending,
  the load checks whether the target already holds rows with `__x_source_version`
  greater than `L`. If it does, an earlier attempt already appended this range, so the
  load only records `handuflow.sourceVersion` and appends nothing.

  This check reads the data itself, not Delta transaction ids. A system restore
  (`RESTORE TABLE`) rolls back data and table properties but not transaction ids, so
  only the data-based check stays correct after a restore.

  The append itself is also an idempotent Delta write (`txnAppId` =
  `handuflow:APPEND_LOAD:<target table id>`, `txnVersion` = `V`), which Delta checks
  inside the commit: of two overlapping runs that both passed the check above for the
  same `V`, only one appends. When Delta skips the append but the target does not hold
  rows of the range (it was restored), the rows are appended under a transaction id of
  their own.

### INCREMENTAL_CDC

One `MERGE` from staging into the target on the key:

- An upsert for a key not in the target inserts the row.
- An upsert for an existing key whose `__x_row_hash` differs updates the business and
  metadata columns.
- An upsert for an existing key with the same hash does nothing.
- A delete removes the target row. A delete for a key the target does not have does
  nothing.

After every load, the target's business columns hold exactly the source snapshot at `V`.

### SCD_TYPE_2

One `MERGE` from staging into the target, so closing old versions and inserting new ones
happen in the same commit:

- **Upsert, key has no current row** (new, or previously deleted): insert a new current
  version.
- **Upsert, hash differs from the current row:** close the current row
  (`__x_valid_to = load time`, `__x_is_current = false`) and insert a new current
  version with `__x_valid_from = load time`.
- **Upsert, same hash as the current row:** nothing.
- **Delete, key has a current row:** close it and set `__x_is_deleted = true`.
- **Delete, key has no current row:** nothing.

These rules hold after every load:

- Each key has at most one current row.
- A row is current exactly when its `__x_valid_to` is `NULL`.
- A deleted row is never current.
- A key's versions never overlap in time. Each closed version ends exactly when the next
  version of that key starts, unless the key was deleted in between.
- The current rows' business columns hold exactly the source snapshot at `V`, without
  the keys deleted at the source.

History has one version per key per load. Several changes to a key between two runs
become a single new version.

## Schema changes in the source

- **`FULL_LOAD`:** the target takes the new schema.
- **`APPEND_LOAD`, `INCREMENTAL_CDC` and `SCD_TYPE_2`:**
  - An **added** column is added to the target. Rows loaded before it have `NULL` there.
  - A **removed** column stays in the target. Rows loaded after the removal have `NULL`
    there.
  - A **type change** of an existing column fails the load with
    `SCHEMA_CHANGE_INCOMPATIBLE` before anything is written to the target.

`feed_specs.enforce_schema`, when set, selects and casts the change set to its fields
before staging. It works the same way for every load type. A non-null value that its
type cannot hold (`'x'` or `3000000000` as an `integer`, `99999999999.99` as
`decimal(10,2)`) fails the load with `ENFORCE_SCHEMA_MISMATCH` before the target is
written, whatever `spark.sql.ansi.enabled` says; it is never loaded as `NULL` or as a
wrapped number.

## Re-runs

A load can stop after writing the target but before recording `handuflow.sourceVersion`.
The next run then applies the same change range again, and none of the load types
duplicates or loses data:

- **`FULL_LOAD`:** the overwrite produces the same table.
- **`APPEND_LOAD`:** target rows with `__x_source_version > L` show that the range was
  already appended, so nothing is appended again.
- **`INCREMENTAL_CDC`:** upserts with the same hash do nothing, and deletes of missing
  keys do nothing. A snapshot comparison compares with the target itself, so it also
  converges when the source was restored before the re-run.
- **`SCD_TYPE_2`:** upserts with the same hash as the current row do nothing, and deletes
  of keys without a current row do nothing.

## Overlapping runs

Two runs of the same feed should not run at the same time; handu-flow has no run lock.
When they do overlap (a scheduler overrun, a retry started while the first attempt is
still alive), the load guards against the common cases:

- Right before writing the target, an incremental load checks that the target's
  `handuflow.sourceVersion` and Delta table id are what it planned with. If another run
  recorded progress in the meantime, this run writes nothing and starts again from
  step 1 (it then usually finds the source unchanged).
- The same check runs again after the target commit, before recording progress. If
  another run recorded progress while this run wrote the target, this run's commit may
  have overwritten the other run's changes: it sets `handuflow.sourceVersion` to the
  lower of the two versions (so the range is applied again) and starts again.
- The staging table has one name per target, so another run can rewrite it between this
  run's staging write and its target load. Staged rows carry this run's `__x_run_id` and
  load time; reading a row of another run fails the target commit (nothing is
  committed), and a staging table that was replaced is detected after the target load.
  Either way progress is not recorded and the run starts again from step 1.
- `APPEND_LOAD` appends with Delta transaction ids keyed on the target and `V`, so two
  runs that pinned the same `V` never both append it.

After three attempts the load fails with `CONCURRENT_LOAD`; run it again later. These
guards narrow the window but are not a lock: runs that pinned different versions `V`
and pass the checks within moments of each other can still both write. Schedule each
feed so that its runs never overlap.

## Choosing a load type

| Use | When the source |
|---|---|
| `FULL_LOAD` | Is small, or is fully rewritten each time |
| `APPEND_LOAD` | Only ever grows (events, logs, transactions) |
| `INCREMENTAL_CDC` | Is large and changes in place, and only the current state matters |
| `SCD_TYPE_2` | Changes in place, and you need to know what each key looked like at any past time |

To enable the change feed on a source table:

```sql
ALTER TABLE <source> SET TBLPROPERTIES (delta.enableChangeDataFeed = true)
```

Change data is only recorded from that point on. A target can only be loaded
incrementally from versions after the change feed was enabled. Otherwise the load stops
with `CHANGE_FEED_UNAVAILABLE`; see "Recovering from CHANGE_FEED_UNAVAILABLE".

## Reference

### Table properties

| Property | Set on | Meaning |
|---|---|---|
| `handuflow.loadType` | target | Load type that manages the target |
| `handuflow.sourceVersion` | target | Source version `V` the target holds (`L` for the next run) |
| `handuflow.sourceTableId` | target | Delta table id of the source. If it changes, the source was recreated: `FULL_LOAD` reloads, the other load types fail with `SOURCE_VERSION_REGRESSED`. |
| `handuflow.nextLoadMode` | target, by an operator | `SNAPSHOT_COMPARISON`: the next incremental load uses a snapshot comparison instead of the change feed, then removes the property. Other values are ignored with a WARNING. |

An initial load creates the target with these properties in the same commit as its
data. Later loads set them in one `ALTER TABLE` commit right after the data commit.

### APPEND_LOAD re-runs when the source moved on

The `__x_source_version` check above also covers a re-run that pins a newer `V` than
the attempt that stopped. Let `M` be the highest `__x_source_version` above `L` in the
target. That attempt appended every insert up to `M`, so the re-run reads the changes
after `M` instead of after `L`. With an unchanged source (`M = V`) nothing is appended,
as described above; otherwise only the later inserts are appended.

### LoadResult

| Field | Meaning |
|---|---|
| `records_read` | Rows read from the source: the snapshot (initial load and `FULL_LOAD`), the change feed rows, or both snapshots (snapshot comparison) |
| `records_inserted`, `records_updated`, `records_deleted` | What the target commit did. For `SCD_TYPE_2`, `records_updated` counts versions closed because their key changed, and `records_deleted` versions closed because their key was deleted. The counts come from this load's own commit (the metrics its `MERGE` returns, its tagged append commit, or version 0 of a new target), never from a later commit such as auto compaction; a load whose write Delta skipped because it changed nothing reports 0 |
| `records_written` | Rows written to the target: inserted plus updated |
| `source_version` | The pinned source version `V` (`-1` for a `FULL_LOAD` source without a Delta version) |
| `target_version` | The target's Delta version after the load and its maintenance |
| `load_mode` | `INITIAL`, `INCREMENTAL`, `SNAPSHOT_COMPARISON`, `RELOAD` (`FULL_LOAD`) or `UNCHANGED` |

### Error codes

| Error | Code |
|---|---|
| `SOURCE_VERSION_REGRESSED` | `HF-LOAD-010` |
| `CHANGE_FEED_NOT_ENABLED` | `HF-LOAD-011` |
| `CHANGE_FEED_UNAVAILABLE` | `HF-LOAD-012` |
| `LOAD_TYPE_MISMATCH` | `HF-LOAD-013` |
| `TARGET_NOT_MANAGED` | `HF-LOAD-014` |
| `RESERVED_COLUMN` | `HF-LOAD-015` |
| `KEY_COLUMN_MISSING` | `HF-LOAD-016` |
| `NULL_KEY` | `HF-LOAD-017` |
| `DUPLICATE_KEY` | `HF-LOAD-018` |
| `SCHEMA_CHANGE_INCOMPATIBLE` | `HF-LOAD-019` |
| `CUSTOM_SELECTION_NOT_SUPPORTED` (custom selection enabled on a change-feed load type that skipped validation) | `HF-LOAD-020` |
| `CHANGE_FEED_READ_FAILED` (reading the change data failed for another reason than missing data; recoverable) | `HF-LOAD-021` |
| `CONCURRENT_LOAD` (another run kept loading the target during this run; recoverable) | `HF-LOAD-022` |
| `PARTITIONING_FAILED` (applying `partition_columns` in step 8 failed, after the data and progress commits) | `HF-LOAD-023` |
| `CUSTOM_SELECTION_NOT_A_QUERY` (the custom selection SQL file is not one read-only query; nothing ran) | `HF-LOAD-024` |
| `LOAD_TIME_NOT_AFTER_TARGET` (`SCD_TYPE_2`: the driver's clock is not later than the target's newest validity time; recoverable) | `HF-LOAD-025` |

The validation errors are `LOAD_TYPE_REQUIRES_DELTA` (`HF-VALIDATION-103`),
`LOAD_TYPE_CUSTOM_SELECTION_UNSUPPORTED` (`HF-VALIDATION-104`) and
`TARGET_WRITTEN_BY_SEVERAL_FEEDS` (`HF-VALIDATION-105`).
