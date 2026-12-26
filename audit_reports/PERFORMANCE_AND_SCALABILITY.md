# Performance and scalability

"Measured" means run in this audit. "By reasoning" means read from the code, not measured.
**Nothing here shows that petabyte tables or hundreds of feeds work.**

## Measured: all four load types on the final code

Local Spark with 4 task slots, 2 GB driver memory, 5 columns, one key column. The strategies ran
directly, without the lease and the orchestrator. The change load inserts 0.5 %, updates 1 % and
deletes 0.5 % of the rows; for `APPEND_LOAD` it only inserts. One run each.

| 1,000,000 rows | First load | Change load | Before the audit (first / change) |
|---|---|---|---|
| `FULL_LOAD` | 7.1 s | 6.9 s | 8.1 / 7.4 s |
| `APPEND_LOAD` | 5.2 s | 4.1 s | 5.0 / 4.4 s |
| `INCREMENTAL_CDC` | 5.0 s | 6.0 s | 5.4 / 6.3 s |
| `SCD_TYPE_2` | 5.0 s | 6.5 s | 4.8 / 6.4 s |

The differences are within noise: no slowdown, and no speed-up claimed. A run beside another
project's build was up to twice as slow and is not used here. At 10,000, 100,000 and 1,000,000
rows every target was exact: 0 missing, 0 extra, 0 duplicate rows.

| Rows written to shuffle, 1,000,000 rows | Before | After |
|---|---|---|
| `INCREMENTAL_CDC` change load | 2,110,430 | 1,145,505 |
| `INCREMENTAL_CDC`, 5 changed rows | 1,750,213 | 750,248 |
| `SCD_TYPE_2` change load | 3,140,388 | 2,175,463 |
| `SCD_TYPE_2`, 5 changed rows | 2,750,208 | 1,750,243 |

The bytes shrink less (CDC change load: 100.8 to 95.9 MB), because the dropped rows were only keys.
The number of Spark jobs does not grow with the rows. The new column checks add up to 3 jobs per
keyed load.

Other measurements:

- The lease adds about 1 s to acquire and release, and about 1 s to a small load.
- Reading the target's history took 0.7 s at 13,000 commits.
- Each quality check is one query instead of two or three.

## Changed

| Item | Before | After |
|---|---|---|
| Feeds loading at once in a wave | as many as the wave has | `max_parallel_feeds`, default 32 |
| Lease renewals | one after the other | 8 at once |
| A stage that fills every task slot | the lease ran out, the load failed on each retry | the lease is renewed before the commit |

## By reasoning

- `FULL_LOAD` reads the source once and staging four times, and rewrites the target.
- Keyed loads still scan the target's key and hash columns on each load. The `MERGE` has no
  partition filter; adding one would be wrong when a row changes its partition.
- `duplicate_check` and `custom_check` each scan their table; the other checks of a table share a
  scan.
- A restore writes no data files: Delta's `RESTORE` refers to the old ones. Checking a restore point
  opens every data file of every recorded version once, so it takes long for tables with many files.
- With many feeds at once, the driver's memory and the cluster's scheduler are the limits.
  Lower `max_parallel_feeds` when the driver is small.
- Where Delta's transaction class cannot be used (O-01), set `[LOAD_LEASE] duration_seconds` above
  the longest single stage.

## NOT TESTED

Tables above 2,000,000 rows (`tests/scale` passed with that many, on one machine), skewed keys at
scale, clusters, object stores, the FAIR scheduler, many real feeds in one run, and restores of many
or large tables.
