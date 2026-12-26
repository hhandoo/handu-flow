# Performance report

> **Figures from before the last fixes.** The numbers here belong to commit `f55c4f2`. The
> complete regression, scale scenario and benchmark had not run on the final code then; see
> `audit_reports/PERFORMANCE_AND_SCALABILITY.md` for later measurements.

One machine: 20 threads, 54 GB memory, WSL2. Spark `local[16]`, 20 GB driver memory, 64
shuffle partitions, PySpark 4.3.0, delta-spark 4.5.0, Java 21. **All data was in memory
(tmpfs), so storage time is missing**: a real disk or object store is slower. Each value is
one measurement. Nothing is extrapolated.

## Benchmark

One feed with one check. The first load reads the whole table. The second reads 1 % updates,
0.5 % inserts and 0.5 % deletes. The third finds nothing new. After the first two, the target
was compared with the expected rows in both directions: **no difference in any of the 20
cases**.

| Rows | Load type | First load (s) | Next load (s) | Nothing new (s) | Spark jobs | Peak JVM memory (GB) |
|---|---|---|---|---|---|---|
| 1,000 | `FULL_LOAD` | 17.5 | 11.1 | 7.1 | 67 / 81 / 34 | 5.7 |
| 1,000 | `APPEND_LOAD` | 15.2 | 10.6 | 3.2 | 65 / 87 / 34 | 5.3 |
| 1,000 | `INCREMENTAL_CDC` | 17.9 | 13.5 | 3.8 | 71 / 96 / 34 | 5.9 |
| 1,000 | `SCD_TYPE_2` | 17.6 | 13.8 | 3.8 | 71 / 106 / 34 | 5.6 |
| 100,000 | `FULL_LOAD` | 16.2 | 11.4 | 3.9 | 68 / 81 / 34 | 5.8 |
| 100,000 | `APPEND_LOAD` | 17.1 | 11.2 | 3.7 | 67 / 86 / 34 | 6.2 |
| 100,000 | `INCREMENTAL_CDC` | 17.6 | 12.5 | 3.3 | 70 / 96 / 34 | 6.9 |
| 100,000 | `SCD_TYPE_2` | 15.7 | 13.4 | 3.8 | 71 / 106 / 34 | 5.9 |
| 1,000,000 | `FULL_LOAD` | 16.2 | 11.5 | 3.6 | 67 / 81 / 34 | 5.9 |
| 1,000,000 | `APPEND_LOAD` | 15.8 | 10.7 | 3.4 | 65 / 86 / 34 | 5.6 |
| 1,000,000 | `INCREMENTAL_CDC` | 17.0 | 13.9 | 3.8 | 71 / 96 / 34 | 6.1 |
| 1,000,000 | `SCD_TYPE_2` | 16.9 | 15.1 | 3.4 | 72 / 108 / 34 | 7.8 |
| 5,000,000 | `FULL_LOAD` | 20.5 | 15.2 | 3.6 | 68 / 81 / 34 | 8.4 |
| 5,000,000 | `APPEND_LOAD` | 19.0 | 10.7 | 3.5 | 67 / 86 / 34 | 7.7 |
| 5,000,000 | `INCREMENTAL_CDC` | 22.9 | 14.7 | 3.7 | 72 / 97 / 34 | 8.8 |
| 5,000,000 | `SCD_TYPE_2` | 21.1 | 17.7 | 3.6 | 73 / 108 / 34 | 8.3 |
| 10,000,000 | `FULL_LOAD` | 24.5 | 19.8 | 3.8 | 68 / 82 / 34 | 11.6 |
| 10,000,000 | `APPEND_LOAD` | 23.2 | 11.9 | 3.7 | 66 / 86 / 34 | 9.7 |
| 10,000,000 | `INCREMENTAL_CDC` | 28.9 | 16.2 | 3.4 | 72 / 97 / 34 | 10.4 |
| 10,000,000 | `SCD_TYPE_2` | 29.3 | 19.3 | 3.7 | 72 / 109 / 34 | 10.2 |

"Spark jobs" are for the three runs. Peak memory depends on the memory Spark is allowed to
use; it is not the least that is needed.

## What it shows

- **A fixed cost dominates small loads.** A first load of 1,000 rows takes 15 to 18 s, one of
  10 million 23 to 29 s. The first run also includes the start-up work of a new Spark
  session.
- **A run with nothing new takes 3 to 7 s**: validation, checks, the lease and reading the history.
- **The next load grows slowly**: at 10 million rows and 200,000 changes it takes 12 to
  20 s.
- Many small feeds are therefore the expensive case. Feeds in one wave run in parallel.

## Scale scenario

Four feeds, one per load type, in one project: eight tests with updates, deletes, NULL
changes, key changes, a `MERGE`, a lost progress record and a new column. Every target is
compared with rows rebuilt from the source history.

| Rows | Result | Time (s) |
|---|---|---|
| 1,000 | 8 of 8 | 418 |
| 100,000 | 8 of 8 | 494 |
| 1,000,000 | 8 of 8 | 708 |
| 5,000,000 | 8 of 8 | 1121 |
| 10,000,000 | **Not completed**: 5 of 8 passed, then stopped | - |

The run with 10 million rows was stopped by the safety limit of the test set-up: its data
outgrew the 28 GB memory disk. No check had failed. It was not repeated,
because the benchmark covers this size.

## Not measured

A cluster, an object store, tables above 10 million rows, wide tables, skewed keys, and many
feeds at once.
