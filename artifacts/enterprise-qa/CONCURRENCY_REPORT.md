# Concurrency report

> **Figures from before the last fixes.** The numbers here belong to commit `f55c4f2`. The
> complete regression, scale scenario and benchmark have not run on the final code yet; see
> `HANDOVER.md`.

## What was found

In the first tested version, two overlapping `APPEND_LOAD` runs could append the same
rows twice (C30, P1), and checks could pass on rows that were not the rows loaded (C18).
Both are fixed: by a lease on each target and by one pinned source version per run.

## What was tested

- A second run while the first holds the lease: refused at once by default
  (`APPEND_LOAD`, `FULL_LOAD`), or loads after the first when it may wait (`APPEND_LOAD`,
  `SCD_TYPE_2`).
- A run that stalls, loses its lease and wakes up after a newer run committed, for all
  four load types: it cannot set the target back.
- A crashed holder: taken over by another process after its lease expired.
- A driver killed between two feeds: finished feeds stay loaded, unfinished ones are
  unchanged. The next run is refused until the lease expires or is broken, then loads the
  rest.
- Commits to a source while checks run: the run checks and loads one version.
- Another writer that replaces or adds to the staging table: nothing foreign is loaded.
- Many feeds in one wave, and two projects in one process: no mixed logs or settings.

## What is not covered

- **One machine only.** No test ran with several hosts, on a cluster, or on an object
  store. `docs/load-types.md` lists the platforms that still need a test.
- **Writers outside handu-flow** do not respect the lease.
- **S3 with several drivers** needs a Delta log store with put-if-absent. Without it Delta
  itself is not safe.
- After a crash, a target stays locked for up to `duration_seconds` plus
  `skew_allowance_seconds` (20 minutes by default). `break_target_lease` ends that at once.
