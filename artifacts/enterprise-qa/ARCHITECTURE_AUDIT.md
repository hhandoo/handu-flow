# Architecture audit

Scope: the code in `src/handuflow` on `dev`. The design itself is described in
`docs/ARCHITECTURE.md` and `docs/load-types.md`; this report judges it.

## How a run works

Configuration and validation, then a lease on every target, one pinned version of every
source, `PRE_LOAD` checks, the loads in dependency waves, `POST_LOAD` checks, and the
release of the leases on every exit path.

## Strengths

- **One commit per target.** Rows go to a staging table; the target changes in one Delta
  commit or not at all.
- **Progress is recorded after the data.** A crash between the two repeats a range, and
  every load type can repeat a range without duplicates or losses.
- **Fencing does not depend on clocks.** The lease token is a Delta transaction id, so
  Delta itself rejects a commit of a run that lost its lease.
- **Checked rows are loaded rows.** Checks and loads read the same source version.
- **One error hierarchy.** Every failure is a `HanduflowError` with a stable code.

## Weak points and their consequences

| Point | Consequence | State |
|---|---|---|
| No transaction across tables | If a wave fails, targets that already loaded stay loaded | By design, documented |
| Progress, `OPTIMIZE` and `VACUUM` commits carry no lease token | At worst a stale run lowers the recorded version, and the next run repeats a range | By design, documented |
| Writers other than handu-flow ignore the lease | They can still change a target during a load | By design, documented |
| The change feed is Delta's | It returns invalid text and very old dates changed. The loads recognise such rows and take them from the table, or refuse (NEW-adversarial-2, -3, L-10). A later Delta version could change other values: the test of the feed's own behaviour must run for each new version | Fixed; watch on upgrades |
| `custom_selection` and `custom_check` are free SQL | Named tables of a selection are read at one version; tables behind a view cannot be, so the next run corrects a change made meanwhile (C40). Checks are guarded against changes | Fixed; limit documented |
| Skip settings are switched off for the whole Spark session | Loads that need this wait for each other | Documented |
| A lease costs at least two commits per target and run, also when nothing changed | Longer table history; a fixed cost per feed that dominates small loads | Documented; see `PERFORMANCE_REPORT.md` |
| Importing the package loads PySpark | Tools that only need validation still pay for it | Accepted |
| Restore points | Designed in `docs/restore.md`, **not implemented** | Documented |

## Verdict

The design is sound for batch loads into Delta tables. No finding calls for a redesign.
Its open question is the platform: everything was tested on a local file system.
