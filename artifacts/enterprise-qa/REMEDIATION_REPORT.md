# Remediation report

How the defects in `DEFECT_REGISTER.md` were fixed and how that was checked.

## Process

1. Testers wrote tests that show a defect. Independent verifiers ran each test again and
   confirmed the defect, corrected its severity, or rejected it.
2. Each fix came with a regression test. Someone other than the author reviewed the
   significant fixes.
3. Findings of those reviews were fixed and checked again.
4. The full suite ran on the result.

## Main changes

| Area | Change | Defects |
|---|---|---|
| Overlapping runs | A lease on each target; Delta rejects late commits | C30 |
| Checked rows are loaded rows | One pinned source version per run | C18 |
| Staging | One table per target; a load accepts only its own staging commit | C56, L-1 |
| Change feed | Errors told apart; ranges split at schema changes; own repartitioning skipped | C25, C27, C48, L-2, NEW-cdc-1, NEW-spark_delta-2 |
| Re-runs | A restored source no longer leaves the target different | C24 |
| Values | Strict casts, stable hashes, no values silently turned into NULL | C29 (part), C50, NEW-adversarial-1, -7, L-4 |
| Lost source files | The load fails instead of leaving rows out | C35, L-3 |
| Custom SQL | Exactly one read-only query | C16 |
| Validation | Every file that is loaded is validated; more mistakes are found before a run | C01 to C07, C09, NEW-validation-1 to -4 |
| Names and paths | Everything placed in SQL is quoted; logs stay in their folder | C10, C47, C59, C60, NEW-security-1 to -3 |
| Release | Pinned actions, safe re-runs, version check, tested versions in the title | C66, C72, C73 |

## Changes in behaviour a user can notice

- A run that meets another run of the same project fails with `HF-LOAD-023` unless it is
  allowed to wait.
- Statements in custom SQL, empty partition values and invalid casts are refused.
- Targets get lease commits in their history.
- **Upgrade every scheduler and driver of a project at the same time:** older versions do
  not respect the lease.

`CHANGELOG.md` has the full list.

## Not fixed

Four defects are open by the owner's decision: C29 (map part), C40, NEW-adversarial-2 and
NEW-adversarial-3. Fixing C29 would change stored hashes and rewrite existing targets.
