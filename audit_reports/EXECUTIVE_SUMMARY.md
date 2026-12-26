# Executive summary

Audit of handu-flow, 25 and 26 December 2026, base commit `b66cac0`.

**Outcome.** The audit found 7 serious defects (4 P0, 3 P1). All 33 findings are fixed, and the
system restore was added. On the tested setup no known defect loses, duplicates or silently
corrupts rows. The package is ready for a controlled pilot, not yet for petabyte tables, hundreds
of feeds or cloud platforms: those were not tested.

| | P0 | P1 | P2 | P3 | Total |
|---|---|---|---|---|---|
| Found | 4 | 3 | 12 | 14 | 33 |
| Fixed | 4 | 3 | 12 | 14 | 33 |
| Open | 0 | 0 | 0 | 0 | 0 |

The table counts the audit itself. The work on release 1.1.0 after it (26 December) found 10 more
defects, 7 of them silent: wrong, missing, repeated or old rows, or a wrong check result. All are
fixed; `CODE_AUDIT.md` lists them under "Found while preparing 1.1.0".

Independent reviews of the fixes and of the restore found more defects, in code that was never
released. All confirmed ones are fixed too; `CODE_AUDIT.md` lists them.

The four P0 defects were silent:

1. After a run with an append-only target, the caller's own later writes to Delta tables were
   skipped without an error.
2. A field added to `enforce_schema` stayed empty for all existing rows.
3. A column that was dropped and added again kept its old values.
4. The same for a field inside a struct, array or map.

Defects 2 to 4 concern `INCREMENTAL_CDC` and `SCD_TYPE_2`. **Targets loaded with an earlier release
may already be affected**: see `PRODUCTION_READINESS.md`, "Before production".

**System restore.** After each complete run handu-flow records the state of all targets together,
and one call puts them all back, or none. Runs then load nothing until you release them. With
default settings it reaches back about 7 days. Contract and limits: `docs/restore.md`.

**Tests.** A full regression of 2,245 integration and QA tests passed: 2,244 passed, none failed,
1 was skipped because it needs root. One defect was fixed after it, and the 1,063
tests of the affected areas ran again: 1,062 passed, and one ran out of time on the overloaded
machine and passed when repeated alone. 543 unit tests and 8 tests with 2,000,000 rows passed.
After the changes for 1.1.0, all 2,305 integration
and QA tests ran again: 2,303 passed, none failed, 2 were skipped. 554 unit tests passed.
`TEST_RESULTS.md` has the details, including the failures of the runs before.

**Decisions of the owner, carried out:** `nullable: false` in `enforce_schema` is enforced, and the
evidence files under `artifacts/` that nothing needs were removed.

Reports: `CODE_AUDIT.md`, `DATA_CORRECTNESS_AUDIT.md`, `TEST_RESULTS.md`,
`PERFORMANCE_AND_SCALABILITY.md`, `SECURITY_AUDIT.md`, `CHANGELOG_AUDIT.md`,
`PRODUCTION_READINESS.md`.
