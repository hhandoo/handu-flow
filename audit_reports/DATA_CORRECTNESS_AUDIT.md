# Data correctness audit

Status words: PASS, FAIL, BLOCKED, NOT TESTED, RISK ACCEPTED. PASS means that tests which ran on
the final code cover the invariant, on local Spark 4.3.0 and Delta 4.5.0. The counts of these
runs are in `TEST_RESULTS.md`. Finding numbers (A-..) are those of `CODE_AUDIT.md`.

V is the source version a run pins, L the source version of the last recorded progress.

## FULL_LOAD

| Invariant | Status | How tested |
|---|---|---|
| The target equals the source at V | PASS | `tests/qa/full/test_qa_full_core.py`, `test_qa_full_pinning.py`; random histories |
| A failed load leaves the old target readable | PASS | `test_qa_full_failures.py`, `test_qa_full_process_death.py` |
| An unchanged source writes nothing | PASS | `test_qa_full_core.py` |
| A changed `enforce_schema` is followed even when the source is unchanged | PASS after fix A-14 | `test_qa_columns_without_values.py` |

## APPEND_LOAD

| Invariant | Status | How tested |
|---|---|---|
| Every inserted source row arrives exactly once | PASS | `tests/qa/append/test_qa_append_core.py`, `test_qa_append_rerun.py`; random histories |
| Updates and deletes are not applied | PASS | `test_qa_append_core.py` |
| A rerun after a crash adds nothing twice | PASS | `test_qa_append_process_death.py` |
| Rows without a unique column whose history cannot be separated | RISK ACCEPTED | Refused with `HF-LOAD-012`: loud, by design |

## INCREMENTAL_CDC

| Invariant | Status | How tested |
|---|---|---|
| The target equals the source at V for every key | PASS | `tests/qa/cdc/` (basics, sequences, keys, property); random histories |
| Every column of a loaded row holds the source's value | PASS after fixes A-02, A-03, A-04 | `test_qa_columns_without_values.py` |
| `NULL` or duplicate keys are refused before writing | PASS | `test_qa_cdc_keys.py`, `test_qa_cdc_key_defects.py` |
| A restored source or target is detected | PASS | `test_qa_cdc_restore.py` |

## SCD_TYPE_2

| Invariant | Status | How tested |
|---|---|---|
| One current row per key; validity periods do not overlap | PASS | `tests/qa/scd2/`; the random histories checked it after every load |
| Closed rows never change | PASS | Random histories compared all closed rows before and after each load |
| Current rows equal the source at V | PASS after fixes A-02, A-03, A-04 | `test_qa_columns_without_values.py`, `test_qa_scd2_schema.py` |
| A driver clock that is behind never breaks the validity periods | PASS | `test_qa_scd2_time_and_concurrency.py` |

## Idempotency

PASS. A rerun with the same V does nothing. A rerun after a crash repeats the range from L with the
same transaction ids, and Delta skips what is already there. Processes were killed between the
steps of all four load types (`*_process_death*.py`).

## Duplicate prevention

PASS. Keyed loads refuse duplicate source keys. `APPEND_LOAD` relies on transaction ids and the
lease. Two overlapping runs: one gets the target, the other fails with `HF-LOAD-023`
(`tests/qa/concurrency/test_qa_overlapping_runs.py`).

## Transaction safety

- One Delta commit writes one target. PASS.
- A run that lost its lease cannot commit: PASS (`test_lease_fencing.py`, and
  `test_a_run_that_lost_its_lease_meanwhile_is_still_refused`).
- `ALTER TABLE` cannot be fenced by Delta. The lease is checked right before each one. RISK ACCEPTED.
- Several target tables do not change as one. RISK ACCEPTED, documented.
- **A-01**: the leaked session made Delta skip the *caller's* later appends. Reproduced on the
  original code (3 rows appended, 0 stored). PASS after the fix (`test_active_session.py`).

## Checkpoint consistency

PASS. Progress (L) is a table property of the target, written after the data commit, so a crash
between the two repeats work and never skips it (`test_qa_cdc_faults_progress.py`,
`test_qa_failure_progress.py`). A Delta history that cannot be read stops the load instead of
counting as "no version" (O-07, fixed; `test_qa_required_fields_and_reads.py`).

## Schema evolution

| Case | Status |
|---|---|
| New column | PASS: loaded, older rows are `NULL` as in the source |
| Dropped column | PASS: the target keeps the column and its old values, now recorded in `handuflow.staleColumns` |
| Column dropped and added again, also nested, dotted, or through `REPLACE COLUMNS` | PASS after fix: refused with `HF-LOAD-019`, and a recovery that was tested |
| Field added to `enforce_schema` | PASS after fix: refused, same recovery |
| `VARCHAR(n)` widened | PASS after fix A-12 |
| `VARCHAR(n)` changed to `STRING` | PASS after fix O-02: the target follows, unless the owner set its limit |
| `CHAR(n)` changed to `VARCHAR` or `STRING` | PASS after fix: keyed loads refuse it with `HF-LOAD-019`, and a recovery that was tested |
| `enforce_schema` with `nullable: false` | PASS after fix A-23: a `NULL` stops the load before the target is written |

## System restore

| Invariant | Status | How tested (`tests/qa/restore`) |
|---|---|---|
| Every target holds exactly the recorded rows, schema, partitioning and progress | PASS | all four load types, alone and chained; special table properties |
| All targets or none | PASS | failure at each table, failed rollback, lost lease |
| A mix of states is never loaded onto | PASS | interrupt, and a driver killed with SIGKILL between two tables |
| The next runs neither skip nor repeat a row | PASS | targets compared with the source after the release |
| A version that is gone is refused before any change | PASS | vacuumed files, log clean-up, dropped and recreated table |
| No run overlaps a restore | PASS, local | runs, restores and waiting runs against each other |
| `APPEND_LOAD` adds no row twice after a restore | PASS | behind a restored keyed target, behind by several versions, partitioning and column type taken back, feeds the point does not cover |
| `APPEND_LOAD` of **another** system behind a restored target | RISK ACCEPTED | handu-flow cannot see it; documented |
| Several targets change in one transaction | RISK ACCEPTED | Delta has none; readers can see a restore half done. Documented. |

## Data quality

| Invariant | Status | How tested |
|---|---|---|
| A failed `PRE_LOAD` check stops the load | PASS | `tests/qa/dq/`, `tests/integration/orchestrator` |
| Checks see the rows that are loaded | PASS | `test_qa_dq_run_snapshot.py` |
| A threshold can fail | PASS after fix A-09 (`.nan`) | `test_qa_validation_feed_fields.py` |
| Range bounds are exact at clock changes and extreme dates | PASS after fix A-10 | `test_dq_one_pass.py` |
| Any column name works | PASS after fix A-11 | `test_dq_one_pass.py` |

## Random histories

One specialist ran 76 loads over random insert, update, delete and merge histories and compared
each target with an independent model: 0 mismatches. Crashes were injected after staging and after
the target commit. Limits: this ran on the *original* load code, a small sample, without the lease,
and without dropped or renamed columns, which is where A-02 to A-04 were found by targeted probes.

## If you ran an earlier release

A target of `INCREMENTAL_CDC` or `SCD_TYPE_2` may already hold wrong values if a column was dropped
and added again, or if a field was added to `enforce_schema`. A new run cannot always detect it
afterwards. Set `handuflow.nextLoadMode = 'SNAPSHOT_COMPARISON'` once on such targets.

## Not tested

Cloud object stores, Unity Catalog, Databricks, Spark Connect, Windows, clusters, clock skew
between hosts, and hundreds of real feeds in one run.
