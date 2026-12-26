---
title: "Load types: full, append, incremental CDC, SCD Type 2"
description: "What FULL_LOAD, APPEND_LOAD, INCREMENTAL_CDC and SCD_TYPE_2 guarantee on Delta Lake: keys, re-runs, schema changes and recovery."
---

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
        result is a successful `LoadResult` with 0 rows. The same holds when `V` is newer
        only because of commits that change no row: when the source is the target of another
        feed, every run takes and releases a lease on it, and may record progress in its
        properties, vacuum it, or run a `MERGE` that finds nothing to change. A `VACUUM` by
        anyone counts as well, an `OPTIMIZE` does not. (When the first of those commits is more
        than a day old, the load records `V`, so that it stays within the source's history.)
    - `L < V`: an **incremental load**, from the change feed for versions `L+1 … V`.
        `FULL_LOAD` reloads the snapshot at `V`, also when the only new commit is an
        `OPTIMIZE`. An `APPEND_LOAD` that reads a `FULL_LOAD` target appends every row of each
        such reload again: prefer `INCREMENTAL_CDC` in one of the two places.
    - `L > V`: the source went back in time (it was replaced by an older copy; `RESTORE
        TABLE` makes a new version, so it does not lead here). The load
        fails with `SOURCE_VERSION_REGRESSED`. To recover, drop the target and run again
        (initial load). Exception: when `handuflow.sourceTableId` shows that the source was
        recreated, `FULL_LOAD` reloads the snapshot at `V` whatever the version numbers (see
        "Table properties"). When `FULL_LOAD` cannot read the source's table id, it reloads
        rather than report the target unchanged.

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

    - Delta stores an empty `STRING` (`''`) or `BINARY` partition value, and the text
        `__HIVE_DEFAULT_PARTITION__`, as the null partition, so it would read back as
        `NULL`. A load with such a row to write fails with `PARTITION_VALUE_EMPTY`
        before the target is written. A change of `partition_columns` on an existing target
        that holds one fails with `PARTITIONING_FAILED` and leaves the partitioning as it
        was. Do not partition on a column that can hold one; to recover, see "Empty
        partition values" below.
    - Changing `partition_columns` of an existing target rewrites the whole table, and
        the target's change feed shows that commit as a delete and an insert of every row.
        For an `APPEND_LOAD`, `INCREMENTAL_CDC` or `SCD_TYPE_2` target this is a commit of
        its own, which handu-flow marks (`;step=partitioning` in its `userMetadata`). A feed
        that reads the target as its source is not affected: `APPEND_LOAD` skips a marked
        commit, and for `INCREMENTAL_CDC` and `SCD_TYPE_2` the rows are unchanged.
    - A `FULL_LOAD` target gets its new partitioning in the same commit as its new rows, so
        that commit is not marked. An `APPEND_LOAD` with such a commit in its range, or one
        where something else repartitioned the source, fails with `CHANGE_FEED_UNAVAILABLE`
        instead of appending every row again; see "Recovering from CHANGE_FEED_UNAVAILABLE".
        For this the load compares the partition columns before and after every commit of
        the range that overwrote the source. Where Spark does not say what they were (a
        Spark Connect session), a range with an overwrite fails the same way.
        Other consumers of the change feed see the rewrite.

9. **Report.** Return a `LoadResult` with the rows read, inserted, updated, deleted and
    written.

If a run stops between steps 6 and 7, the next run reads the same change range again.
Every load type is safe to re-run in that case: see "Re-runs" below.

Before step 1 the run already holds a lease on the target, and `V` in step 1 is the
version the run pinned for this source before its `PRE_LOAD` checks (see "Overlapping
runs" below). Right before step 6, an incremental load also reads the target's
`handuflow.sourceVersion` again. If another run of the same feed recorded progress in
the meantime, this run writes nothing and starts again from step 1.

A load also returns the target's Delta version after its commit (and after any
optimize). The system restore point of a run records the state of every target after
all loads (see `restore.md`).

## Keys

The business key is `feed_specs.composite_key` when that list is given, otherwise
`[feed_specs.primary_key]`.

`INCREMENTAL_CDC` and `SCD_TYPE_2` match on the key and refuse bad keys:

- A key column missing from the source: `KEY_COLUMN_MISSING`.
- A null in any key column of the change set: `NULL_KEY`.
- The same key twice in an initial-load snapshot, twice in one source commit, or twice
    in the source snapshot at `V` for a key whose changes in `L+1 … V` show it was held
    twice (see "Turning the change feed into one change per key"): `DUPLICATE_KEY`. The
    error's `value` holds the key's values as strings (any value, such as a timestamp in
    year 1, can be reported). A key column may have any non-reserved name, `count`
    included.

`APPEND_LOAD` does not match on keys.

### After a bad key

When a null key, or the same key twice in one commit, was refused or stopped by a `PRE_LOAD` check,
correcting the source is not enough: the bad commit stays in the change feed, so the next incremental
load reads it again and fails again. (A second row for a key that came in a commit of its own is
harmless once it is deleted.) Correct the source, then let the next load compare the two tables
instead of reading the change feed:

```sql
ALTER TABLE curated.customers
SET TBLPROPERTIES ('handuflow.nextLoadMode' = 'SNAPSHOT_COMPARISON');
```

Do the same for an `APPEND_LOAD` whose source you corrected by deleting rows and inserting them again:
reading the change feed would append every one of those inserts.

Run again. The load clears the property when it succeeds. Do not drop the target: a
`SCD_TYPE_2` target would lose its history.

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
| An existing target is a Delta table (copied `handuflow.*` properties on another format do not count) | `APPEND_LOAD`, `INCREMENTAL_CDC`, `SCD_TYPE_2` | load | `TARGET_NOT_MANAGED` |
| No source column starts with `__x_` or is named `_change_type`, `_commit_version` or `_commit_timestamp` | all | load | `RESERVED_COLUMN` |

`FULL_LOAD` still replaces an existing target that has no `handuflow.loadType`, as it
always has. It refuses a target that another load type manages. This stops, for example,
a `FULL_LOAD` feed from overwriting `SCD_TYPE_2` history.

`CHANGE_FEED_UNAVAILABLE` is only raised when the change data (or a snapshot) really
does not exist or can never be read as things are: Delta reports it missing, a change data
or data file was vacuumed, the history no longer holds the versions, the change feed cannot
be read across a schema change, or Delta refuses the version for its age ("Source versions older
than the retention" below). Any other failure while reading it (a network or
storage error, a lost executor) is `CHANGE_FEED_READ_FAILED`. Nothing has been written then and the change data may
still exist: run the load again, and do not drop the target.

A load never reads its source (a table, the change feed, an older snapshot, or a
`custom_selection` query) with Spark's `spark.sql.files.ignoreMissingFiles` or `spark.sql.files.ignoreCorruptFiles`
on, since those would silently leave out rows. When the session has either
set to `true`, the load switches both off while it reads them (for the whole
SparkSession, so reads of other feeds running at that moment are strict too), keeps the
change rows it read for the rest of the load, and puts the settings back. Loads that do
this wait for each other, so leave both settings off for feeds to load side by side.

### Empty partition values

A load refused with `PARTITION_VALUE_EMPTY` (`HF-LOAD-030`) wrote nothing to the target.
Map the value (`''` below; an empty `BINARY` and `__HIVE_DEFAULT_PARTITION__` are the
same) to another one in the source and run it again. Two cases need more:

- **`APPEND_LOAD`:** the change feed still holds the original insert, so every later run is
    refused too. Correct the source, then set `handuflow.nextLoadMode` to
    `SNAPSHOT_COMPARISON` on the target (next section): the corrected row is appended. So is
    the new version of every other row that was updated in the source since the last load,
    which the change feed would have ignored; check for such rows first.
- **`''` is a valid value and the target is already partitioned on the column:** removing
    the column from `partition_columns` is not enough, because a load applies the new
    partitioning only after it has written its rows. While no load runs, rewrite the target
    without that partition column yourself (an overwrite with `overwriteSchema`), and remove
    the column from `partition_columns`.

Text that is not valid UTF-8 (and a `BINARY` value whose bytes are not) is refused the same
way: Delta would store U+FFFD in place of the invalid bytes, so two different values could
become one. The two cases above apply to it as well.

### Source versions older than the retention

Delta refuses to read a version of a table whose commit is older than the table's
`delta.deletedFileRetentionDuration`, which is 7 days unless it is set, even when `VACUUM`
has not removed any file (the latest version can always be read). This meets:

- a feed that did not run for longer than that: the first commit after its last loaded version
    is too old;
- a snapshot comparison, an `APPEND_LOAD` of a source that was overwritten, and some
    `APPEND_LOAD`s of "Values the change feed alters", which read the last loaded version
    itself. It can be old although the feed runs every day, when the source rarely changes.

The load then fails with `CHANGE_FEED_UNAVAILABLE`, writes nothing, and names this property in
the reason. Do not drop the target. Find the time of the commit `handuflow.sourceVersion` (a
property of the target) in `DESCRIBE HISTORY <source>`, raise the retention of the **source**
above its age, and run the load again:

```sql
ALTER TABLE <source> SET TBLPROPERTIES (
  'delta.logRetentionDuration' = 'interval 60 days',
  'delta.deletedFileRetentionDuration' = 'interval 60 days')
```

- Never set either lower than it is. Delta requires the first to be at least as long as the
    second (30 days if it is not named), and only looks at the values in the same command.
- When another feed writes the source, raise `feed_meta.vacuum_hours` of that feed as well
    before it runs again: each of its loads sets the retention from it, and its `VACUUM` then
    removes the files.

Nothing is lost as long as `VACUUM` has not removed the files, and Delta has not cleaned up the log
entries of those versions (it does so by itself after `delta.logRetentionDuration`, 30 days by
default). If either is gone, the load fails with `CHANGE_FEED_UNAVAILABLE` for that reason, and the
next section applies. Set the retention ahead of time for every source whose feed may pause for longer than a week.

### Recovering from CHANGE_FEED_UNAVAILABLE

When the reason names `delta.deletedFileRetentionDuration`, follow the section above instead.
Otherwise set this property on the target:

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

- `INCREMENTAL_CDC` loses only the values of columns the source has dropped (the target
    holds the current state).
- `APPEND_LOAD` **loses every appended row that the source no longer holds** at `V`
    (rows deleted or updated at the source since they were appended).
- `SCD_TYPE_2` **loses all history**: only the current state at `V` is loaded.

A feed that reads the dropped target then stops with `HF-LOAD-010`, unless it is a `FULL_LOAD`.

Keep a copy of an `APPEND_LOAD` or `SCD_TYPE_2` target before dropping it.
`SOURCE_VERSION_REGRESSED` (the source was recreated or went back in time) has the same
recovery and the same losses.

## Feeds that read another feed's target

A feed may read the target of another feed of the project. It then needs:

1. **`feed_meta.depends_on`** with the other feed's id, so that it loads after it.
2. **`feed_specs.enforce_schema`** with the business columns to take. The target also holds the
    metadata columns below, and a source whose columns start with `__x_` is refused with
    `RESERVED_COLUMN` (`HF-LOAD-015`). A `FULL_LOAD` can name its columns in a
    `custom_selection` query instead.
3. **The Change Data Feed on that target**, unless the reading feed is a `FULL_LOAD`. With the
    session setting `spark.databricks.delta.properties.defaults.enableChangeDataFeed = true`,
    new targets are created with it.

Do not put a `PRE_LOAD` check on such a source: these checks run before the first load, when the
table does not exist yet. Use a `POST_LOAD` check of the feed that writes it. Avoid an
`APPEND_LOAD` behind a `FULL_LOAD`: it appends every row of each reload again.

## Column names that need column mapping

Delta allows a space or one of `,;{}()=` in a column name only in a table with column mapping.
When a source has such a name, the staging table and a new target are created with
`delta.columnMapping.mode = name`. For an existing target it is turned on with one `ALTER TABLE`
right before the load that brings such a column. Older Delta readers cannot read a table with
column mapping, and it cannot be taken back easily. Other targets are not touched.

Delta refuses to create such a table together with the change data feed. When the session turns the
feed on by default, a new target is created without it, and the load turns it on with an
`ALTER TABLE` right after. The property `handuflow.changeDataFeedPending` marks a target for which
that is still to be done, so that the next run can do it. A feed that reads this target can read
its changes from that version on.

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
    collided; a valid text that spells exactly that is written the same way, so that it
    differs too), and a `MAP` whose keys are `BINARY`, `ARRAY` or `STRUCT` is written as the
    array of its entries sorted by key (to_json alone wrote such a key as a JVM object
    identity, different on every read).
- A `MAP` with other keys is written with its entries sorted by key, since a map has no
    order: the same entries stored in another order give the same hash. (A map that holds a
    key twice, which Spark never writes, is written in its stored order.)

- A `VARIANT` is written with the types it holds, so that `'2020-01-01'` as a string and as a
    date have different hashes. Elements of arrays are looked at one by one, up to four arrays or
    objects deep. Deeper than that, a change of only the type of one element, with the same
    text, is not seen.

Releases up to 1.0.1 wrote a map in its stored order and a `VARIANT` without its types, so a row
with one can get another hash after an upgrade although nothing in it changed. For a table with
a `MAP` or `VARIANT` column,
`INCREMENTAL_CDC` and `SCD_TYPE_2` therefore compare the values the target holds as well,
and do not count such a row as changed.

### Values the change feed alters

Delta's change feed returns some values differently from the table (measured with Delta
4.5):

- a `STRING` that is not valid UTF-8 comes back with U+FFFD for the invalid bytes;
- a `DATE` or `TIMESTAMP` from 1582-10-05 to 1582-10-14 comes back on 1582-10-15;
- a `TIMESTAMP` before 1900 in an hour that the clocks of the JVM's time zone went through
    twice comes back as the later one (an hour or less, but a whole day in Alaska in 1867).

The incremental load types recognise such rows, also when the value is inside an array, map
or struct, and take them from the source table, so the target holds the exact value:

- `INCREMENTAL_CDC` and `SCD_TYPE_2` take the row of such a key from the source snapshot at
    `V`. When the key itself holds such a value, that key, and every key that looks like it in
    the change feed, is compared between that snapshot and the target. (When
    `enforce_schema` changes the type of a key column, all keys are compared.)
- `APPEND_LOAD` looks at the data files the commit added. When they hold no such value, the
    rows of the change feed are exact and are used. Otherwise it takes the inserted rows from
    those files. When one commit also updated or copied rows that look the same in the change
    feed but are not, the load fails with `CHANGE_FEED_UNAVAILABLE` rather than guess; see
    "Recovering from CHANGE_FEED_UNAVAILABLE".

This costs extra reads of the source when the changed rows hold text with U+FFFD or
timestamps before 1900 (such as `0001-01-01` used for "unknown"):

- `INCREMENTAL_CDC` and `SCD_TYPE_2`: one read per load; such a key makes every load that
    changes it slower.
- `APPEND_LOAD`: **one read for every source commit that inserted such a row** since the last
    load (10 such commits were measured to read the source 10 to 11 times more). Delta skips
    data files in these reads when the new rows have increasing numbers or times in one of the
    first columns; otherwise each one reads the whole table. For a large source with many small
    commits, run the load often, or store `NULL` for "unknown".


Delta itself can also miss such a text in a filter (`WHERE name = <text>` finds nothing,
because of its data skipping); `hex(name) = '...'` finds it. handu-flow matches keys with
joins, which are not affected.

Rows that releases up to 1.0.1 loaded with altered values are corrected when their key
changes again, or for all keys by one snapshot comparison (`handuflow.nextLoadMode`,
above). `INCREMENTAL_CDC` and `SCD_TYPE_2` run it with the next load, `APPEND_LOAD` with the next one
that finds the source changed. One case is left: when the
source replaced the invalid bytes of such a row with U+FFFD itself, and changed nothing else in
it, the hash recorded by 1.0.1 equals that of the new row, so the target keeps the old bytes
until another column of the row changes.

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

One case needs no comparison: `APPEND_LOAD` when each `RESTORE` was made by
[restore()](restore.md) and none took back a change that was already loaded. A system restore
leaves a chained source and its target like that. The load then reads the change feed and leaves out the commits the `RESTORE` took back. A comparison
would append each row the source updated since `L`.

In every other case (and when the target property `handuflow.nextLoadMode` asks for it, see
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
    columns) are appended. Rows are compared as `EXCEPT ALL` compares them, counting how
    often each occurs, but the appended rows are the snapshot's own rows, value for value
    (`-0.0` stays `-0.0`). `MAP` and `VARIANT` columns (also nested), which Spark cannot
    compare, are compared by the row hash (below) of just those columns, for a `VARIANT`
    together with the types it holds. The snapshot at `L` is
    aligned onto the schema at `V` before `feed_specs.enforce_schema` is applied, as on
    the change feed path: a column added since `L` is `NULL` there.

The load logs at WARNING that it used a snapshot comparison, and why. The source snapshot
at `L` must be readable for every load type: every data file of it is checked before
anything is written. If either snapshot does not exist any more (a data file was
vacuumed, or its commit log was cleaned up), the load fails with
`CHANGE_FEED_UNAVAILABLE` (a read that fails for another reason is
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
    need the snapshot, unless the change feed altered their values (see "Values the change
    feed alters").

## Loading the target from staging

### FULL_LOAD

The target is overwritten with the staging rows in one commit, schema included. Added
source columns appear, dropped ones disappear and type changes apply.

With `custom_selection`, the SQL file's query replaces the source read. Every Delta table
the query names is read at one version, noted when the load is planned: the declared source
at `V`, any other table at its latest version. A commit to one of them while the load runs
is loaded by the next run.

The target is loaded again when any of these changed since the last load, even if the
source did not: the text of the query, the version of a table it reads, the text of a view
it reads, or whether `custom_selection` is enabled. The load records a fingerprint of them
in the target property `handuflow.selectionFingerprint`. The first run after an upgrade from
a release without it loads the target once.

What this cannot cover:

- A table read through a **view**, or named in a form that takes no version
    (`TABLE name`, `IDENTIFIER(...)`), is read at its latest version when the query runs, so
    a commit during the load can already be included; the next run then loads the target
    again. For a feed with `PRE_LOAD` checks, a source read
    that way must not change during the load (`SOURCE_CHANGED_SINCE_CHECKS`, see "The run
    snapshot and its limits").
- For a feed with `PRE_LOAD` checks, the same holds for a query that reads anything without a
    version (a Parquet or JDBC table, a function such as `table_changes`), also when it names
    the source directly: a commit to the source during the load is refused.
- When the query reads something without a version, the session has SQL variables
    (`DECLARE VARIABLE`), or Spark does not say what the query reads (a Spark Connect session), the target is loaded on
    every run.
- A query that uses the clock (`current_date`, `now`, `'today'`, ...) is loaded again on
    every new day, not at every moment. Other functions whose result varies (`rand`, `uuid`) and
    user-defined functions do not start a load.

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
        there. When `enforce_schema` lists the column, the load stops with
        `ENFORCE_SCHEMA_MISMATCH` (`HF-LOAD-005`): take it out of the list.
    - A **type change** of an existing column fails the load with
        `SCHEMA_CHANGE_INCOMPATIBLE` before anything is written to the target, unless
        `enforce_schema` casts the new type to the one the target has.
    - A column added with a type that needs a Delta table feature the target does not
        have yet: for `TIMESTAMP_NTZ` (also inside a struct, array or map) the load enables
        the target's `timestampNtz` feature in one `ALTER TABLE` commit right before the
        data commit.

    Delta reads a change feed range with a single schema and refuses a range across a
    non-additive schema change (a column dropped or renamed through column mapping, or
    an overwrite with `overwriteSchema`) after an earlier commit of the range. The load
    then reads the range in segments, each starting at such a change and read with its
    own schema, and aligns every segment onto the schema at `V`: a column renamed later
    in the range takes its new name, a column removed later is `NULL` for those rows (as
    for any row loaded after the removal), and a column whose type differs from its type
    at `V` is `SCHEMA_CHANGE_INCOMPATIBLE`. The load logs the segments at WARNING.

    The range is also split where the source's partitioning changed, because Delta reads the commits
    before such a change wrongly otherwise. When it was changed by a key column, `INCREMENTAL_CDC` and
    `SCD_TYPE_2` compare the source snapshots instead.

    **Renamed columns** (column mapping, `ALTER TABLE ... RENAME COLUMN`):

    - `APPEND_LOAD`: the new name is an added column and the old name a removed one.
        Rows already in the target keep their value under the old name; the rows a load
        appends after the rename (including rows inserted before it within the range being
        loaded) have it under the new name.
    - `INCREMENTAL_CDC` and `SCD_TYPE_2`: the change feed only holds the rows that
        changed, but a rename gives every row a value under the new name. The load fails
        with `SCHEMA_CHANGE_INCOMPATIBLE` before anything is written, and so does a column
        dropped and added again under the same name (every row is then `NULL` there, which
        the change feed does not show either). To recover, set
        `handuflow.nextLoadMode = 'SNAPSHOT_COMPARISON'` on the target: the next run
        compares the source snapshot at `V` with the target, so every key whose row changed
        is loaded again (for `SCD_TYPE_2` a new version) and the old column is `NULL` for
        them.

    **Columns the change feed cannot fill** (`INCREMENTAL_CDC` and `SCD_TYPE_2`): the change
    feed only holds changed rows, so a column whose earlier values are not in the target would
    stay `NULL`, or keep old values, for every other key. The load fails with
    `SCHEMA_CHANGE_INCOMPATIBLE` before anything is written, also when the source did not
    change, and the same `handuflow.nextLoadMode` recovery loads the column correctly, for:

    - a field added to `enforce_schema` that the source already had at `L`;
    - a column that is back after loads without it (dropped and added again, or taken out of
        `enforce_schema` and put back). The target property `handuflow.staleColumns` lists them;
    - a field inside a struct, array or map that was dropped and added again.

    With `FULL_LOAD`, a change of `enforce_schema` reloads the target although the source did
    not change.

    **Longer text columns:** when a source `VARCHAR(n)` or `CHAR(n)` column was given a larger
    limit, or was changed to `STRING`, the load gives the target column the same type in one
    `ALTER TABLE` commit right before the data commit, if the target has the type the source
    had at `L`. Any other limit is taken for your own rule and stays: a longer value is
    refused, until you run `ALTER TABLE <target> ALTER COLUMN <column> TYPE STRING`.
    Spark pads `CHAR(n)` values with blanks, so a `CHAR(n)` source column that became `VARCHAR`
    or `STRING` changes every row without a change feed row: `INCREMENTAL_CDC` and `SCD_TYPE_2`
    stop with `SCHEMA_CHANGE_INCOMPATIBLE` and need one snapshot comparison, as above. A limit inside a struct, array
    or map cannot be lifted in Delta.

`feed_specs.enforce_schema`, when set, selects and casts the change set to its fields
before staging. It works the same way for every load type. A non-null value that its
type cannot hold (`'x'` or `3000000000` as an `integer`, `99999999999.99` as
`decimal(10,2)`) fails the load with `ENFORCE_SCHEMA_MISMATCH` before the target is
written, whatever `spark.sql.ansi.enabled` says; it is never loaded as `NULL` or as a
wrapped number.

A field with `nullable: false` must not be `NULL` in any row a load writes: such a row
fails the load with `ENFORCE_SCHEMA_MISMATCH` before the target is written. A `FULL_LOAD`
checks every row; the other load types check the rows of their change set, not rows loaded
earlier. For `INCREMENTAL_CDC` and `SCD_TYPE_2` that is the last state of each changed key,
so a `NULL` corrected in the source by the next run, or a deleted row, is not refused.

For `INCREMENTAL_CDC` and `SCD_TYPE_2`, correcting a value its type cannot hold in the source
is not enough: the change feed of `L+1 … V` still holds the row with the bad value, so every
run keeps failing. After correcting it, set
`handuflow.nextLoadMode = 'SNAPSHOT_COMPARISON'` on the target ("Recovering from
CHANGE_FEED_UNAVAILABLE" above): the next run reads only the snapshots at `L` and `V`.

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

Two runs of the same feed can overlap: a scheduler overrun, a retry started while the
first attempt is still alive, or two schedulers. handu-flow prevents them from writing
one target at the same time with a **lease on each target** (QA defect C30), and makes
every run load exactly the source versions its `PRE_LOAD` checks saw (QA defect C18).

### How a run uses the lease

1. After validation and before the `PRE_LOAD` checks, the run takes the lease on every
    target of the project, in a fixed (sorted) order, so two runs never wait for each
    other in a cycle. A target that does not exist yet has no lease: the commit that
    creates it is the acquire, and exactly one run can make it.
2. If another run holds a lease, this run waits up to `wait_seconds` in total (the
    largest `feed_meta.lease_wait_seconds` of its feeds, otherwise `[LOAD_LEASE]
    wait_seconds`, default `0`), looking again every `poll_seconds`. Then it releases the
    leases it already took and fails with `TARGET_LEASE_HELD` (`HF-LOAD-023`,
    recoverable). Nothing was loaded. The error names the holder (run id, host, epoch,
    when it took the lease) and the call that breaks the lease.
3. With the leases held, the run pins one version `V` of each source (the run
    snapshot). The `PRE_LOAD` checks and the loads read `V`; commits to a source after
    that wait for the next run.
4. Background threads renew the leases every `duration_seconds / 3` for the whole run,
    from the first acquire on, `PRE_LOAD` and `POST_LOAD` included. A commit that finds less
    than `commit_margin_seconds` left renews the lease first.
5. Every commit that changes a target's data (append, `MERGE`, overwrite, partitioning
    rewrite, create) carries the lease token. The leases are released after `POST_LOAD`,
    on every exit path. A failed release is logged and attached to the original error as
    a note; it never replaces it, and the lease then simply expires.

The lease lives in the target's own Delta log, as a Delta idempotent-transaction id
(`handuflow:lease`) whose version is `epoch << 20 | sequence`. Delta skips a commit
whose token is not above the table's current one, and fails one whose read snapshot is
older than a winning commit with the same id. So once a newer epoch has committed, no
commit of an older epoch can land, whatever the clocks or pauses. Acquire, renew,
release and break are change-free commits (`UPDATE <target> SET c = c WHERE false`;
appends of zero rows for renewals and on a `delta.appendOnly` target) whose `userMetadata` is
`handuflow:lease:{...}`: they show in `DESCRIBE HISTORY`, change no row and write no
change-feed row.

### Expiry, takeover and break

- A lease whose holder stopped renewing is taken over after `duration_seconds` plus
    `skew_allowance_seconds`, measured on the waiting run's own clock (or from the
    record's commit time). The new holder logs a WARNING and its acquire record names the
    old run (`taken_over_from`); the `LoadResult` reports it in `lease_taken_over_from`.
- A run that lost its lease (expired, taken over, broken, or three failed renewals in a
    row) commits nothing more to that target and fails with `TARGET_LEASE_LOST`
    (`HF-LOAD-024`, recoverable). Its progress may be lower than its data; the next run
    applies the range again, which every load type does safely ("Re-runs").
- `handuflow.break_target_lease(spark, "db.table", "reason")` fences the current holder
    at once (a forced acquire at the next epoch, then a release) and returns the epoch.
    Use it only when the holder is known to be gone or must be stopped.
- `handuflow.lease_status(spark, "db.table")` reads the newest lease record: holder run
    id, host, epoch, operation, age and estimated expiry. It writes nothing.
- When a run with a pinned `V` finds that another run already recorded progress past
    `V` (for example a run that waited for a first load), it fails with
    `CONCURRENT_LOAD` (`HF-LOAD-022`) and writes nothing, instead of
    `SOURCE_VERSION_REGRESSED`.

### What is guaranteed

- At most one run holds a given epoch of a target's lease.
- No fenced commit of a run whose lease expired, was taken over or was broken lands
    after the newer epoch's commit. A stalled run cannot set a target, or its
    `handuflow.sourceVersion`, back to an older version.
- Safety never depends on a clock. Clock skew or a long pause can only cause an early
    takeover; the old run then fails with `TARGET_LEASE_LOST`.
- A crashed holder is taken over automatically; a manual break exists.
- Lease commits change no row and write no change-feed row; streaming readers of the
    target get nothing from them.
- The shared `SparkSession` configuration is never changed by the lease.

### What is not guaranteed

- **No multi-table atomicity.** The lease, the data commit and the progress commit are
    separate commits, and each target is still committed on its own: if a wave fails,
    targets that already committed stay committed. Staging tables and sources are not
    leased.
- **Not every commit is fenced.** The progress `ALTER TABLE ... SET TBLPROPERTIES`, the
    one that sets the `VACUUM` retention, the one that enables the `timestampNtz` table
    feature, the `handuflow.nextLoadMode` removal, `OPTIMIZE` and `VACUUM` cannot carry a token; they
    are only guarded by a lease check right before them. At worst a stale progress write
    lowers `handuflow.sourceVersion` to a version whose data is already in the target
    (re-work on the next run, not duplicates or lost rows).
- **Only handu-flow writers of this version are fenced.** External writers, older
    handu-flow versions and runs with `[LOAD_LEASE] enabled = false` do not take or
    respect the lease. Upgrade every scheduler and driver of a project at the same time.
- **Dropping and recreating a target during a load is not fenced** (the new table has
    no lease). Do it only while no load runs.
- A target with `delta.setTransactionRetentionDuration` set is refused with
    `TARGET_LEASE_UNSUPPORTED` (`HF-LOAD-025`), because Delta could forget the token.
- S3 with several drivers needs a put-if-absent log store (S3DynamoDBLogStore or a
    commit coordinator); without it Delta itself is unsafe. Local file systems, HDFS,
    ADLS and GCS are fine.
- **Not verified yet:** cloud object stores, Unity Catalog (including catalog-managed
    commits), Spark Connect and Databricks Runtime. Concurrency was tested with a few
    threads and processes on one machine.
- **Long stages.** A renewal is a commit the driver makes alone, without a Spark task, so a
    stage that uses every task slot does not hold it up. It uses Delta's own transaction
    class, which is not a public API (tested with Delta 4.5). Where that class cannot be used
    (another Delta version or platform), the run says so in the log and renews with SQL, which
    is a small Spark job and waits behind such a stage. The run then renews the lease itself
    before its next commit; but if the stage lasts longer than
    `duration_seconds + skew_allowance_seconds`, another run may take the lease over, and this
    run stops with `HF-LOAD-024`. There, set `duration_seconds` above your longest stage.
- **Checkpoints.** A renewal never writes Delta's checkpoint, which is a Spark job. When a
    renewal has the version a checkpoint is due at, the next one comes
    `delta.checkpointInterval` commits later.
- **Liveness cost.** A takeover that comes too early (a pause longer than the lease) or
    three failed renewals abort a healthy long load. Each target gets about two extra
    commits per run (acquire and release) plus one per renewal, so its history and its
    checkpoints grow faster; size `duration_seconds` above the longest single commit.
- A run whose target set is idle still takes and releases the leases (there is no
    read-only "unchanged" shortcut).

### The run snapshot and its limits

The `PRE_LOAD` checks read each source at `V` with Delta time travel. A `custom_check`
runs your SQL, which always reads the latest version, so the run checks that the feed's
table is at `V` before and after the SQL; if it moved, the run pins again and re-runs
only the affected check groups, up to three times, then fails with
`SOURCE_CHANGED_DURING_CHECK` (`HF-DATA-QUALITY-017`). A `FULL_LOAD` `custom_selection`
reads the source at `V` itself; where that is not possible or not certain (the source is read
through a view, or the query also reads a table without versions), a feed with `PRE_LOAD`
checks gets the same guard and fails with
`SOURCE_CHANGED_SINCE_CHECKS` (`HF-LOAD-026`); so does a source that was recreated after
it was pinned. Nothing is written in either case. Limits:

- A chained feed (its source is the target of a feed in its `depends_on`) loads the
    upstream feed's output of this run; its `PRE_LOAD` checks see that table as it was
    before the run, so only `POST_LOAD` checks cover the rows it loads.
- Views and non-Delta sources cannot be pinned; they behave as before (WARNING when
    the feed has `PRE_LOAD` checks).
- The pins are per table, taken one after the other: not a consistent cut across
    tables. SQL in `custom_check` is only guarded for the feed's own table.
- A busy source can make a `custom_check` fail repeatedly, and a `custom_selection` that
    reads it through a view.

### Without the lease

`[LOAD_LEASE] enabled = false` turns the lease off; sources are still pinned (see
above). Only these guards remain, which narrow the window but are not a lock:

- Right before writing the target, an incremental load checks that the target's
    `handuflow.sourceVersion` and Delta table id are what it planned with. If another run
    recorded progress in the meantime, this run writes nothing and starts again from
    step 1 (it then usually finds the source unchanged).
- The same check runs again after the target commit, before recording progress. If
    another run recorded progress while this run wrote the target, this run's commit may
    have overwritten the other run's changes: it sets `handuflow.sourceVersion` to the
    lower of the two versions (so the range is applied again) and starts again.
- The staging table has one name per target, so another run can rewrite it between this
    run's staging write and its target load. The staging commit carries a tag of its own;
    if the tag is gone before the target write, nothing is written. The query that writes
    the target also fails, committing nothing, when a staged row does not carry this run's
    `__x_run_id` and load time, or when the number of staged rows is not the number this
    run staged. (A MERGE that has nothing to insert from an emptied staging table may
    succeed without changing the target; the tag, checked again before progress is
    recorded, finds that.) The run then starts again from step 1. These checks also stay on with the
    lease.
- `APPEND_LOAD` appends with Delta transaction ids keyed on the target and `V`
    (`handuflow:APPEND_LOAD:<target id>`), so two runs that pinned the same `V` never both
    append it.

After three attempts the load fails with `CONCURRENT_LOAD`; run it again later. Runs
that pinned different versions `V` and pass the checks within moments of each other can
still both write, so without the lease, schedule each feed so that its runs never
overlap.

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
| `handuflow.selectionFingerprint` | target (`FULL_LOAD`) | What a `custom_selection` result depends on: a SHA-256 of the query and its views, and the version of each table, named by a hash. If it changes, the target is loaded again; `unknown`: load every time; empty: loaded without a `custom_selection` |
| `handuflow.changeDataFeedPending` | target | `true` while the change data feed of a new target with column mapping still has to be turned on ([why](#column-names-that-need-column-mapping)). |
| `handuflow.staleColumns` | target (`INCREMENTAL_CDC`, `SCD_TYPE_2`) | JSON list of the target columns the last load did not supply. They keep old values, so a load that would supply one again needs a snapshot comparison. |
| `handuflow.nextLoadMode` | target, by an operator | `SNAPSHOT_COMPARISON`: the next incremental load uses a snapshot comparison instead of the change feed, then removes the property. Other values are ignored with a WARNING. |

An initial load creates the target with these properties in the same commit as its
data (for every load type, `FULL_LOAD` included). Later loads set them in one
`ALTER TABLE` commit right after the data commit. A `FULL_LOAD` that replaces an
existing target without `handuflow.loadType` overwrites it and then sets the properties
in that `ALTER TABLE` commit.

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
| `lease_epoch` | Epoch of the lease the load held on the target (`None` without a lease) |
| `lease_waited_seconds` | Seconds the run waited for the target's lease |
| `lease_taken_over_from` | Run id of the expired holder this run took the lease over from, else `None` |
| `lease_commits` | Commits of this load on the target that carried its lease (append, `MERGE`, overwrite, create, partitioning). Acquire, renew and release are not counted |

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
| `TARGET_LEASE_HELD` (another run holds the target's lease; nothing written; recoverable) | `HF-LOAD-023` |
| `TARGET_LEASE_LOST` (this run's lease expired, was taken over or broken; recoverable) | `HF-LOAD-024` |
| `TARGET_LEASE_UNSUPPORTED` (the target cannot hold a lease) | `HF-LOAD-025` |
| `SOURCE_CHANGED_SINCE_CHECKS` (the source changed after the `PRE_LOAD` checks pinned it; recoverable) | `HF-LOAD-026` |
| `PARTITIONING_FAILED` (applying `partition_columns` in step 8 failed, after the data and progress commits) | `HF-LOAD-027` |
| `CUSTOM_SELECTION_NOT_A_QUERY` (the custom selection SQL file is not one read-only query; nothing ran) | `HF-LOAD-028` |
| `PARTITION_VALUE_EMPTY` (a row to load has an empty value in a partition column; the target was not written) | `HF-LOAD-030` |
| `LOAD_TIME_NOT_AFTER_TARGET` (`SCD_TYPE_2`: the driver's clock is not later than the target's newest validity time; recoverable) | `HF-LOAD-029` |

The validation errors are `LOAD_TYPE_REQUIRES_DELTA` (`HF-VALIDATION-103`),
`LOAD_TYPE_CUSTOM_SELECTION_UNSUPPORTED` (`HF-VALIDATION-104`) and
`TARGET_WRITTEN_BY_SEVERAL_FEEDS` (`HF-VALIDATION-105`).
